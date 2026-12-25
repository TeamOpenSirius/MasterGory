# MasterGory

[![CI](https://github.com/TeamOpenSirius/MasterGory/actions/workflows/ci.yml/badge.svg)](https://github.com/TeamOpenSirius/MasterGory/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/TeamOpenSirius/MasterGory.svg)](https://pkg.go.dev/github.com/TeamOpenSirius/MasterGory)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

Pure Go reader, LZ4 codec, and generic in-memory index library for Cysharp [MasterMemory](https://github.com/Cysharp/MasterMemory) binary databases (`mastermemory.db`).

## Features

- **Zero-copy header parsing**: Reads MasterMemory's MessagePack header (`map<string, [offset, length]>`) with strict bounds validation without eagerly decompressing unused tables.
- **MessagePack-CSharp LZ4 support**: Full encode & decode support for both `Lz4Block` (ext `99`) and `Lz4BlockArray` (ext `98`, 64 KiB chunked), plus plain uncompressed tables.
- **Generic typed decoding**: Decode positional `[Key(n)]` records directly into Go structs via `DecodeTable[T]`, or inspect dynamically via `DecodeRows`.
- **In-memory indexes**:
  - `UniqueTable[K, T]` — O(1) primary-key lookup (supports composite keys via comparable Go structs).
  - `GroupTable[K, T]` — O(1) non-unique secondary-key grouping.
  - `RangeTable[K, T]` — O(log n) sorted binary-search lookups (`Find`, `FindClosest`, `FindRange`, `Min`, `Max`).
- **Lock-free hot reload**: `Store[T]` wraps `atomic.Pointer[T]` for zero-lock master-data swaps at runtime.

## Installation

```bash
go get github.com/TeamOpenSirius/MasterGory
```

Requires Go 1.25 or later.

## Usage

### Opening a database and decoding typed tables

MasterMemory serializes records as positional MessagePack arrays matching C# `[Key(n)]` attributes. Add `_msgpack struct{} \`msgpack:",as_array"\`` to your Go struct:

```go
package main

import (
	"fmt"
	"log"

	mastergory "github.com/TeamOpenSirius/MasterGory"
)

type ItemMaster struct {
	_msgpack struct{} `msgpack:",as_array"`
	ID       int64
	Name     string
	GroupID  int32
}

type CompositeKey struct {
	MusicID    int32
	Difficulty int32
}

func main() {
	db, err := mastergory.OpenFile("mastermemory.db")
	if err != nil {
		log.Fatal(err)
	}

	fmt.Println("Tables:", db.TableNames())

	items, err := mastergory.DecodeTable[ItemMaster](db, "ItemMaster")
	if err != nil {
		log.Fatal(err)
	}

	// O(1) primary-key index
	byID := mastergory.NewUniqueTable(items, func(v ItemMaster) int64 { return v.ID })
	if item, ok := byID.Find(1001); ok {
		fmt.Println("Found item:", item.Name)
	}

	// O(1) secondary-key group index
	byGroup := mastergory.NewGroupTable(items, func(v ItemMaster) int32 { return v.GroupID })
	fmt.Println("Items in group 10:", len(byGroup.Find(10)))

	// O(log n) range & closest lookup
	byRange := mastergory.NewRangeTable(items, func(v ItemMaster) int64 { return v.ID })
	closest, _ := byRange.FindClosest(1050, true) // greatest ID <= 1050
	window := byRange.FindRange(1000, 2000)       // 1000 <= ID <= 2000
	fmt.Println("Closest:", closest.ID, "Window count:", len(window))
}
```

### Lock-free hot reload

```go
type GameMasterSnapshot struct {
	Items *mastergory.UniqueTable[int64, ItemMaster]
}

var store mastergory.Store[GameMasterSnapshot]

// Swap atomically on reload:
store.Swap(&GameMasterSnapshot{Items: byID})

// Read concurrently without locks:
if snap := store.Load(); snap != nil {
	item, ok := snap.Items.Find(1001)
	_, _ = item, ok
}
```

### Standalone MessagePack-CSharp LZ4 helpers

`MasterGory` also exposes `DecompressLz4Ext`, `CompressLz4Block` (ext `99`), and `CompressLz4BlockArray` (ext `98`) for working with MessagePack-CSharp compressed payloads outside of MasterMemory databases.

## License

[MIT](LICENSE)
