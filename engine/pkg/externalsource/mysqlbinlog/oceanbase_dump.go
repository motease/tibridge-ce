// Copyright 2026 TenSafe, Inc.

package mysqlbinlog

import (
	"context"
	"encoding/binary"
	"net"
	"strconv"
	"time"

	"github.com/go-mysql-org/go-mysql/client"
	gomysql "github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/pingcap/ticdc/pkg/errors"
)

type BinlogEventReader interface {
	GetEvent(context.Context) (*replication.BinlogEvent, error)
}

type oceanBaseDump struct {
	events chan *replication.BinlogEvent
	err    error
}

func (dump *oceanBaseDump) GetEvent(ctx context.Context) (*replication.BinlogEvent, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case event, ok := <-dump.events:
		if !ok {
			return nil, dump.err
		}
		return event, nil
	}
}

func OpenOceanBaseBinlog(ctx context.Context, cfg replication.BinlogSyncerConfig, server, file string, offset uint32) (BinlogEventReader, func(), error) {
	if file == "" || offset < 4 || cfg.ServerID == 0 {
		return nil, nil, errUnsupported("OceanBase Binlog dump requires a file, valid offset and nonzero replica ID")
	}
	life, cancel := context.WithCancel(ctx)
	dial := cfg.Dialer
	if dial == nil {
		dial = (&net.Dialer{Timeout: 10 * time.Second}).DialContext
	}
	boundedDial := func(ctx context.Context, network, address string) (net.Conn, error) {
		socket, err := dial(ctx, network, address)
		if err != nil {
			return nil, err
		}
		deadline := time.Now().Add(30 * time.Second)
		if bound, ok := ctx.Deadline(); ok && bound.Before(deadline) {
			deadline = bound
		}
		if err := socket.SetDeadline(deadline); err != nil {
			_ = socket.Close()
			return nil, err
		}
		context.AfterFunc(life, func() { _ = socket.Close() })
		return socket, nil
	}
	address := net.JoinHostPort(cfg.Host, strconv.Itoa(int(cfg.Port)))
	conn, err := client.ConnectWithDialer(life, "tcp", address, cfg.User, cfg.Password, "", boundedDial, func(conn *client.Conn) error {
		conn.SetTLSConfig(cfg.TLSConfig)
		return nil
	})
	if err != nil {
		cancel()
		return nil, nil, ClassifyError(errors.WrapError(errors.ErrMySQLConnectionError, err))
	}
	if err := prepareOceanBaseDump(conn, cfg, server, file, offset); err != nil {
		cancel()
		return nil, nil, ClassifyError(err)
	}
	if err := conn.SetDeadline(time.Time{}); err != nil {
		cancel()
		return nil, nil, errors.WrapError(errors.ErrMySQLConnectionError, err)
	}
	parser := replication.NewBinlogParser()
	parser.SetFlavor(gomysql.MySQLFlavor)
	parser.SetRawMode(cfg.RawModeEnabled)
	parser.SetTimestampStringLocation(cfg.TimestampStringLocation)
	parser.SetVerifyChecksum(true)
	dump := &oceanBaseDump{events: make(chan *replication.BinlogEvent, max(1, cfg.EventCacheCount))}
	go func() {
		defer close(dump.events)
		defer cancel()
		dump.err = dump.read(life, conn, parser)
	}()
	return dump, cancel, nil
}

func prepareOceanBaseDump(conn *client.Conn, cfg replication.BinlogSyncerConfig, server, file string, offset uint32) error {
	if err := replicationIdentity(server)(conn); err != nil {
		return err
	}
	if _, err := conn.Execute("SET @master_binlog_checksum='NONE'"); err != nil {
		return errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	if cfg.HeartbeatPeriod > 0 {
		if _, err := conn.Execute("SET @master_heartbeat_period=" + strconv.FormatInt(int64(cfg.HeartbeatPeriod), 10)); err != nil {
			return errors.WrapError(errors.ErrMySQLQueryError, err)
		}
	}
	packet := make([]byte, 15+len(file))
	packet[4] = gomysql.COM_BINLOG_DUMP
	binary.LittleEndian.PutUint32(packet[5:9], offset)
	binary.LittleEndian.PutUint32(packet[11:15], cfg.ServerID)
	copy(packet[15:], file)
	conn.ResetSequence()
	if err := conn.WritePacket(packet); err != nil {
		return errors.WrapError(errors.ErrMySQLConnectionError, err)
	}
	return nil
}

func (dump *oceanBaseDump) read(ctx context.Context, conn *client.Conn, parser *replication.BinlogParser) error {
	for {
		packet, err := conn.ReadPacket()
		if err != nil {
			return errors.WrapError(errors.ErrMySQLConnectionError, err)
		}
		if len(packet) == 0 {
			return errUnsupported("empty OceanBase Binlog packet")
		}
		if packet[0] == gomysql.ERR_HEADER {
			return ClassifyError(errors.WrapError(errors.ErrMySQLConnectionError, conn.HandleErrorPacket(packet)))
		}
		if packet[0] != gomysql.OK_HEADER {
			return errUnsupported("unexpected OceanBase Binlog packet type: " + strconv.Itoa(int(packet[0])))
		}
		event, err := parser.Parse(packet[1:])
		if err != nil {
			return errors.WrapError(errors.ErrExternalSourceFeed, err, "decode OceanBase Binlog event")
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case dump.events <- event:
		}
	}
}
