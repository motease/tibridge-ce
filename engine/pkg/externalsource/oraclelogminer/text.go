// Copyright 2026 TenSafe, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// See the License for the specific language governing permissions and
// limitations under the License.

package oraclelogminer

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"net"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/externalsource"
	go_ora "github.com/sijms/go-ora/v2"
	"github.com/sijms/go-ora/v2/converters"
	"github.com/sijms/go-ora/v2/network"
)

// OpenDB opens a pool of go-ora sessions on url that read text as Oracle
// converts it (oracleText). The first session it opens reads the character
// set of the database first.
func OpenDB(url string) (*sql.DB, error) {
	return OpenDBAdmitted(url, nil, nil)
}

// OpenDBAdmitted applies connection admission and login pacing to every physical session, including charset discovery.
func OpenDBAdmitted(url string, admission func(context.Context) (func(), error), beforeLogin func(context.Context) error, policies ...*externalsource.RuntimePolicies) (*sql.DB, error) {
	connector, err := newAdmittedConnector(url, admission, beforeLogin)
	if err != nil {
		return nil, err
	}
	var policy *externalsource.RuntimePolicies
	if len(policies) > 0 {
		policy = policies[0]
	}
	return sql.OpenDB(&textConnector{admittedConnector: connector, policies: policy, secret: debugURLPassword(url)}), nil
}

func ProbeLOBsAfterRows(ctx context.Context, url string, admission func(context.Context) (func(), error), beforeLogin func(context.Context) error) (bool, error) {
	connector, err := newAdmittedConnector(url, admission, beforeLogin)
	if err != nil {
		return false, err
	}
	probe := sql.OpenDB(connector)
	defer probe.Close()
	probe.SetMaxIdleConns(0)
	return LOBsAfterRows(ctx, probe)
}

func newAdmittedConnector(url string, admission func(context.Context) (func(), error), beforeLogin func(context.Context) error) (*admittedConnector, error) {
	connector, ok := go_ora.NewConnector(url).(*go_ora.OracleConnector)
	if !ok {
		return nil, errors.ErrExternalSourceFeed.GenWithStackByArgs("go-ora returned no Oracle connector")
	}
	return &admittedConnector{OracleConnector: connector, admission: admission, beforeLogin: beforeLogin}, nil
}

// textConnector installs oracleText for the character set of the database before its first session.
type textConnector struct {
	policies *externalsource.RuntimePolicies
	secret   string
	*admittedConnector
	mu    sync.Mutex
	ready bool
}

func (c *textConnector) Connect(ctx context.Context) (driver.Conn, error) {
	c.mu.Lock()
	if !c.ready {
		if err := c.install(ctx); err != nil {
			c.mu.Unlock()
			return nil, err
		}
		c.ready = true
	}
	c.mu.Unlock()
	conn, err := c.admittedConnector.Connect(ctx)
	if err != nil || c.policies == nil {
		return conn, err
	}
	return newDebugOracleConn(conn, c.policies, c.secret), nil
}

type admittedConnector struct {
	*go_ora.OracleConnector
	admission   func(context.Context) (func(), error)
	beforeLogin func(context.Context) error
}

func (c *admittedConnector) Connect(ctx context.Context) (driver.Conn, error) {
	if c.admission == nil {
		return c.connect(ctx)
	}
	return admittedConnect(ctx, c.connect)
}

func admittedConnect(ctx context.Context, connect func(context.Context) (driver.Conn, error)) (driver.Conn, error) {
	delay := 250 * time.Millisecond
	for attempt := 0; ; attempt++ {
		// Queueing for a slot follows the caller's context, not a new short
		// deadline which would fail healthy tasks behind a long snapshot.
		conn, err := connect(ctx)
		if err == nil {
			return conn, nil
		}
		var oe *network.OracleError
		if attempt == 7 || !errors.As(err, &oe) || (oe.ErrCode != 12516 && oe.ErrCode != 12518 && oe.ErrCode != 12519 && oe.ErrCode != 12520) {
			return nil, err
		}
		if waitErr := sleep(ctx, delay+time.Duration(time.Now().UnixNano()%int64(delay/2))); waitErr != nil {
			return nil, waitErr
		}
		delay = min(2*time.Second, delay*2)
	}
}

func (c *admittedConnector) connect(ctx context.Context) (driver.Conn, error) {
	var release func()
	var dialer *admittedDialer
	if c.admission != nil {
		var err error
		release, err = c.admission(ctx)
		if err != nil {
			return nil, err
		}
		dialer = &admittedDialer{}
		ctx = context.WithValue(ctx, admittedDialerKey{}, dialer)
		defer func() {
			if release != nil {
				dialer.closeAll()
				release()
			}
		}()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.beforeLogin != nil {
		if err := c.beforeLogin(ctx); err != nil {
			return nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if release == nil {
		return c.OracleConnector.Connect(ctx)
	}
	// Use a per-checkout dialer so failed authentication/negotiation cannot
	// retain a socket and its Oracle process after giving back the slot.
	connector := *c.OracleConnector
	connector.Dialer(dialer)
	conn, err := connector.Connect(ctx)
	if err != nil {
		dialer.closeAll()
		return nil, err
	}
	ora, ok := conn.(*go_ora.Connection)
	if !ok {
		_ = conn.Close()
		dialer.closeAll()
		return nil, errors.ErrExternalSourceFeed.GenWithStackByArgs("go-ora returned an unexpected admitted connection")
	}
	out := &admittedOracleConn{Connection: ora, release: release, dialer: dialer}
	release = nil
	return out, nil
}

type admittedDialer struct{ conns []net.Conn }

type admittedDialerKey struct{}

func (d *admittedDialer) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	// go-ora retains the first dialer in its discovered connection config.
	// Route by this checkout's context, otherwise closing the first checkout
	// could close later siblings or miss a failed later login's socket.
	tracker, ok := ctx.Value(admittedDialerKey{}).(*admittedDialer)
	if !ok {
		return nil, errors.ErrExternalSourceFeed.GenWithStackByArgs("admitted Oracle dial lacks a connection owner")
	}
	conn, err := (&net.Dialer{Timeout: 10 * time.Second}).DialContext(ctx, network, address)
	if err == nil {
		tracker.conns = append(tracker.conns, conn)
	}
	return conn, err
}

func (d *admittedDialer) closeAll() {
	for _, conn := range d.conns {
		_ = conn.Close()
	}
}

// Embed the concrete driver so its optional context/query/transaction methods
// remain available to database/sql and the exact flashback resolver.
type admittedOracleConn struct {
	*go_ora.Connection
	release func()
	dialer  *admittedDialer
	once    sync.Once
}

func (c *admittedOracleConn) Close() (err error) {
	c.once.Do(func() {
		err = c.Connection.Close()
		c.dialer.closeAll()
		c.release()
	})
	return err
}

func (c *textConnector) install(ctx context.Context) error {
	connector := *c.admittedConnector
	oracle := *c.OracleConnector
	connector.OracleConnector = &oracle
	probe := sql.OpenDB(&connector)
	defer probe.Close()
	probe.SetMaxIdleConns(0)
	var id int
	err := probe.QueryRowContext(ctx, "SELECT NLS_CHARSET_ID(VALUE) FROM NLS_DATABASE_PARAMETERS "+
		"WHERE PARAMETER = 'NLS_CHARACTERSET'").Scan(&id)
	if err != nil {
		return ClassifyError(err)
	}
	if conv := textConverter(id); conv != nil {
		// the national character set keeps the converter of the server
		go_ora.SetStringConverter(c.OracleConnector, conv, nil)
	}
	return nil
}

// textConverter is oracleText of the character set id, nil for a character
// set whose values go-ora always decodes: a single-byte one or Unicode.
func textConverter(id int) converters.IStringConverter {
	switch {
	case converters.MaxBytePerChar(id) < 2, id >= 870 && id <= 873, id == 2000, id == 2002:
		return nil
	}
	conv := converters.NewStringConverter(id)
	if conv == nil {
		return nil
	}
	return oracleText{conv}
}

// oracleText decodes the text of a multibyte character set such as ZHS16GBK
// as Oracle converts it. A value may end in a lead byte without its trailing
// byte, the half of a character cut by a client that counts bytes: go-ora
// then returns the bytes of the whole value undecoded, which are no UTF-8,
// while Oracle (TO_NCHAR, the SQL_REDO of LogMiner) drops that byte.
type oracleText struct {
	converters.IStringConverter
}

func (t oracleText) Decode(b []byte) string {
	s := t.IStringConverter.Decode(b)
	// A value decoded has other bytes than its own once it holds a byte
	// over ASCII.
	for len(b) > 0 && b[len(b)-1] >= utf8.RuneSelf && s == string(b) {
		b = b[:len(b)-1]
		s = t.IStringConverter.Decode(b)
	}
	return s
}

func (t oracleText) Clone() converters.IStringConverter {
	return oracleText{t.IStringConverter.Clone()}
}
