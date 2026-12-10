# Word count

Run the application from the [development guide](../../APPLICATION_DEVELOPMENT.md) with the Rust toolchain pinned in this repository and Python 3. The Python workers use the standard library. Cargo builds this example independently of the AgentVerse examples.

Open three terminals in `examples/word-count` and run one command in each, in order.

| Terminal | Command |
| --- | --- |
| 1 | `python3 worker.py count_words 9101` |
| 2 | `python3 worker.py format_report 9102` |
| 3 | `cargo run --locked -- "one small example"` |

The caller registers both workers, sends the text to the counter, and passes the count to the formatter. It prints a workflow UUID to stderr and `Word count: 3` to stdout. Run the third command again with your own quoted text. An empty string (`""`) returns `Word count: 0`.

The caller keeps its registry in `registry.db` and workflow history in `executions.db` in the current directory. Stop the two workers with Ctrl-C when you finish.
