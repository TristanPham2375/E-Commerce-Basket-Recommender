# Master notebook

The single integrated notebook will be `CP422_MarketBasket.ipynb`.

During development, it currently resides in the host's `~/cp422/hadoop-spark/myfiles/` directory, alongside the cloned project repository. It will be copied into this directory and tracked by Git after the ETL integration is checked. Teammates should contribute reusable functions and tests under `modules/` and `tests/` rather than committing duplicate one-cell notebooks.

The final notebook must execute from a fresh kernel and display actual results produced by the Hadoop/YARN/Spark environment. Full Docker/bootstrap instructions will live in the root README.
