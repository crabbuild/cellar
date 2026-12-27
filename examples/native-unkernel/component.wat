;; Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
(component
  (import "execute" (func $execute (param "argv" (list string))
    (result (result (tuple s64 (list u8) (list u8)) (error string)))))
  (core module $memory
    (memory (export "memory") 1 1)
    (data (i32.const 0) "\10\00\00\00\05\00\00\00\15\00\00\00\02\00\00\00uname-s")
    ;; The fixture requests a single bounded command and then a budget denial.
    (global $next (mut i32) (i32.const 1024))
    (func (export "realloc") (param i32 i32 i32 i32) (result i32)
      (local $base i32)
      global.get $next local.tee $base local.get 3 i32.add
      i32.const 7 i32.add i32.const -8 i32.and global.set $next local.get $base))
  (core instance $heap (instantiate $memory))
  (core func $lower (canon lower (func $execute)
    (memory $heap "memory") (realloc (func $heap "realloc"))))
  (core module $caller
    (import "heap" "memory" (memory 1 1))
    (import "host" "execute" (func $exec (param i32 i32 i32)))
    (func (export "probe") (result i32)
      ;; Canonical ABI result at 32, payload aligned to eight bytes at 40.
      i32.const 0 i32.const 2 i32.const 32 call $exec
      i32.const 32 i32.load8_u if i32.const 0 return end
      i32.const 40 i64.load i64.eqz
      i32.const 52 i32.load i32.const 6 i32.eq i32.and
      i32.const 60 i32.load i32.eqz i32.and
      i32.const 48 i32.load i32.load i32.const 0x756e694c i32.eq i32.and
      i32.const 48 i32.load i32.load16_u offset=4 i32.const 0x0a78 i32.eq i32.and))
  (core instance $guest (instantiate $caller
    (with "heap" (instance $heap))
    (with "host" (instance (export "execute" (func $lower))))))
  (func (export "probe") (result s32) (canon lift (core func $guest "probe"))))
