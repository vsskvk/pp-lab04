# Лабораторная работа № 4. Пул потоков с отменой и корректным завершением

Пул выполняет задачи из общей очереди. Мягкое завершение обрабатывает
накопленные задачи. Жёсткое завершение очищает очередь, сообщает
работающим задачам об отмене и освобождает ожидающих результат.
Клонируемая ручка `PoolHandle` позволяет задачам добавлять новые задачи в пул.

## Сборка и тесты

Rust 1.85+ (edition 2024).

```sh
cargo build --release
cargo test --release
docker build -t pp-lab04 .
docker run --rm pp-lab04 info
```

## Команды harness

```text
info
sum <W> <tasks>
futures <W> <tasks>
shutdown-wait <W> <tasks> <task_ms>
shutdown-now <W> <tasks> <task_ms>
reject <W>
nested <W> <depth>
stress <W> <tasks>
bench <W> <tasks>
```
