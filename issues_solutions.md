# Issues and Solutions Summary

This document summarizes the key issues found and fixed during this conversation.

## 1) `add_user_to_room` borrow/lifetime and key consistency issue

- File: `src/app.rs`
- Symptom:
  - Returned a reference to a local variable (`r_new`) which would become invalid.
  - Tried to mutate after immutable borrow (`get` + later mutation), causing borrow checker problems.
  - Inserted rooms with inconsistent keys (room id vs room name), conflicting with name-based lookup.
- Root cause:
  - Non-idiomatic `HashMap` access pattern and invalid reference return path.
- Fix:
  - Rewrote logic using `HashMap::entry(name.to_string()).or_insert_with(...)`.
  - Added user directly to the inserted/found room and returned that room reference.
- Result:
  - Method became borrow-safe and consistent with room-name-based access.

## 2) `message_pump` / `msg_receiver` ownership and `'static` spawn issue

- File: `src/app.rs`
- Symptom:
  - `tokio::spawn` captured borrowed receiver and failed with escaping borrow / `'static` lifetime errors.
  - `msg_receiver.recv()` required mutable access but receiver was behind immutable/borrowed reference in some variants.
  - Related call-site mismatch (`msg_rx` / `msg_tx` scope and argument-count errors).
- Root cause:
  - Tried to keep a non-cloneable `mpsc::Receiver` inside shared app state and/or pass borrowed receiver into spawned task.
- Final fix:
  - Refactored app-level channel to `broadcast::Sender<Message>` in `ChatApp`.
  - For each connection, created a dedicated subscriber via `self.msg_sender.subscribe()`.
  - Updated `message_pump` to accept owned `broadcast::Receiver<Message>` and run inside `tokio::spawn`.
  - Handled `broadcast` receive errors (`Lagged` => continue, `Closed` => break).
  - Updated event/send function signatures to use `broadcast::Sender<Message>`.
- Result:
  - Eliminated `msg_receiver` ownership and lifetime conflicts.
  - Preserved ability to clone `ChatApp` for per-connection tasks.

## 3) `handle_stream` `tokio::select!` misuse

- File: `src/app.rs`
- Symptom:
  - Compilation errors like: `Option<...> is not a future`.
  - Type inference noise and break-value mismatch due to malformed select branches.
- Root cause:
  - Used `.await` inside `tokio::select!` branch expressions.
  - Missing complete `Option` branch handling for both inbound socket data and internal user-message queue.
- Fix:
  - Changed select expressions to futures without `.await`:
    - `msg = user_msg_rx.recv()`
    - `data = framed_read.next()`
  - Added explicit match handling:
    - `Some(...)` process
    - `None` return `Ok(())`
    - read errors return `Ok(())` after logging
- Result:
  - `handle_stream` compiles and runs with proper concurrent read/send behavior.

## 4) Client update: CLI room + interactive send loop

- File: `src/bin/client/main.rs`
- Requirement:
  - Read room name from command line.
  - Read message lines in a loop and send to room.
- Fix:
  - Added CLI parsing via `std::env::args().nth(1)`.
  - Added usage error when room is missing.
  - On connect: send `Join <room>`.
  - Spawned background read task to print server responses.
  - Used `BufReader(stdin).lines()` loop to read user input and send `SendMsg` events.
  - On EOF (`Ctrl+D`): send `Leave <room>` and exit.
- Result:
  - Client now supports interactive room messaging from terminal input.

## Validation Notes

- Repeatedly validated with `cargo check -q` after major fixes.
- End state: build passes; only minor warning remained (`new_room` currently unused in `src/app.rs`).

## Practical Run Example

```bash
cargo run --bin client -- chat1
```

Then type messages and press Enter to send. Use `Ctrl+D` to leave and exit.
