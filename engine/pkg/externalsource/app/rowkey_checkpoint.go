// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0

package app

import "sort"

func orderedRowKeyIdentities(o *Options) []*targetRowKeyIdentities {
	byID := make(map[string]*targetRowKeyIdentities)
	for _, object := range o.rowKeyIdentities {
		byID[object.object] = object
	}
	objects := make([]*targetRowKeyIdentities, 0, len(byID))
	for _, object := range byID {
		objects = append(objects, object)
	}
	sort.Slice(objects, func(i, j int) bool { return objects[i].object < objects[j].object })
	return objects
}
