;; Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
(component
  (import "execute" (func $execute (param "argv" (list string))
    (result (result (tuple s64 (list u8) (list u8)) (error string)))))
  (import "upload" (func $upload (param "path" string) (param "contents" (list u8))
    (result (result s64 (error string)))))
  (import "download" (func $download (param "path" string)
    (result (result (list u8) (error string)))))
  (import "fork" (func $fork (result (result s64 (error string)))))
  (import "inspect" (func $inspect (result (result (tuple s64 bool) (error string)))))
  (import "hibernate" (func $hibernate (result (result s64 (error string)))))
  (import "destroy" (func $destroy (result (result (error string)))))
  (core module $memory
    (memory (export "memory") 1 1)
    (data (i32.const 0) "\10\00\00\00\05\00\00\00\15\00\00\00\02\00\00\00uname-s")
    (data (i32.const 128) "/tmp/wit")
    (data (i32.const 144) "\00\ff\01\02")
    (global $next (mut i32) (i32.const 1024))
    (func (export "realloc") (param i32 i32 i32 i32) (result i32)
      (local $base i32)
      global.get $next local.tee $base local.get 3 i32.add
      i32.const 7 i32.add i32.const -8 i32.and global.set $next local.get $base))
  (core instance $heap (instantiate $memory))
  (alias core export $heap "memory" (core memory $mem))
  (alias core export $heap "realloc" (core func $alloc))
  (core func $send (canon lower (func $upload) (memory $mem) (realloc $alloc)))
  (core func $read (canon lower (func $download) (memory $mem) (realloc $alloc)))
  (core func $clone (canon lower (func $fork) (memory $mem) (realloc $alloc)))
  (core func $status (canon lower (func $inspect) (memory $mem) (realloc $alloc)))
  (core func $sleep (canon lower (func $hibernate) (memory $mem) (realloc $alloc)))
  (core func $remove (canon lower (func $destroy) (memory $mem) (realloc $alloc)))
  (core func $lower (canon lower (func $execute)
    (memory $mem) (realloc $alloc)))
  (core module $caller
    (import "heap" "memory" (memory 1 1))
    (import "host" "execute" (func $exec (param i32 i32 i32)))
    (import "host" "upload" (func $upload (param i32 i32 i32 i32 i32)))
    (import "host" "download" (func $download (param i32 i32 i32)))
    (import "host" "fork" (func $fork (param i32)))
    (import "host" "inspect" (func $inspect (param i32)))
    (import "host" "hibernate" (func $hibernate (param i32)))
    (import "host" "destroy" (func $destroy (param i32)))
    (func (export "probe") (result i32)
      ;; Canonical ABI result at 32, payload aligned to eight bytes at 40.
      i32.const 0 i32.const 2 i32.const 32 call $exec
      i32.const 32 i32.load8_u if i32.const 0 return end
      i32.const 40 i64.load i64.eqz
      i32.const 52 i32.load i32.const 6 i32.eq i32.and
      i32.const 60 i32.load i32.eqz i32.and
      i32.const 48 i32.load i32.load i32.const 0x756e694c i32.eq i32.and
      i32.const 48 i32.load i32.load16_u offset=4 i32.const 0x0a78 i32.eq i32.and
      ;; Binary round trip and fork into the single granted destination.
      i32.const 128 i32.const 8 i32.const 144 i32.const 4 i32.const 160 call $upload
      i32.const 160 i32.load8_u i32.eqz i32.and
      i32.const 168 i64.load i64.const 2 i64.eq i32.and
      i32.const 128 i32.const 8 i32.const 160 call $download
      i32.const 160 i32.load8_u i32.eqz i32.and
      i32.const 168 i32.load i32.const 4 i32.eq i32.and
      i32.const 164 i32.load i32.load i32.const 0x0201ff00 i32.eq i32.and
      i32.const 160 call $fork
      i32.const 160 i32.load8_u i32.eqz i32.and
      i32.const 168 i64.load i64.const 1 i64.eq i32.and
      i32.const 160 call $fork
      i32.const 160 i32.load8_u i32.const 1 i32.eq i32.and
      i32.const 64 call $destroy
      i32.const 64 i32.load8_u i32.const 1 i32.eq i32.and
      i32.const 64 call $hibernate
      i32.const 64 i32.load8_u i32.eqz i32.and
      i32.const 88 call $inspect
      i32.const 88 i32.load8_u i32.eqz i32.and
      i32.const 96 i64.load i64.const 2 i64.eq i32.and
      i32.const 104 i32.load8_u i32.eqz i32.and))
  (core instance $guest (instantiate $caller
    (with "heap" (instance $heap))
    (with "host" (instance (export "inspect" (func $status))
                           (export "hibernate" (func $sleep))
                           (export "upload" (func $send))
                           (export "download" (func $read))
                           (export "fork" (func $clone))
                           (export "destroy" (func $remove))
                           (export "execute" (func $lower))))))
  (alias core export $guest "probe" (core func $probe))
  (func (export "probe") (result s32) (canon lift (core func $probe))))
