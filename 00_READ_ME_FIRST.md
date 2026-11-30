# CP422 Group 9 — Start Here

**Project:** Collaborative E-Commerce Market Basket Recommender System  
**Course:** CP422 Programming for Big Data · Wilfrid Laurier University

## For the marker: choose the correct notebook

**To view the team's recorded execution immediately**, open:
`submission/CP422_MarketBasket_Executed_Demo.ipynb` (included in the submitted code ZIP).

That notebook is the **historical, previously executed version** and contains outputs from **all 16 code cells** of the saved-artifact demonstration on the original Windows/WSL2 Hadoop/Spark cluster. The code imports were updated to the standardized module names after execution; the saved outputs were **not** regenerated. The run loaded existing HDFS ETL, FP-Growth, and MapReduce artifacts instead of retraining. Open the file in VS Code or JupyterLab **without clicking Run All** just to inspect its outputs.

**To rerun the full pipeline from the original Instacart CSVs**, open:
[notebook/CP422_MarketBasket.ipynb](notebook/CP422_MarketBasket.ipynb).

The latest source notebook has **35 cells (18 code cells)**, including the **new Section 6.3 on-demand live shopping-cart demonstration**. It runs Module 4 (MapReduce) **before** Module 5 (recommendations). The source notebook has `RUN_ETL=True`, `RUN_FP_TRAINING=True`, `RUN_M5_EVALUATION=True`, and `RUN_M4_HADOOP=True` in the corresponding cells. It intentionally contains **no saved cell outputs** and requires the Docker-hosted Hadoop HDFS/YARN, Spark 3.5.8, JupyterLab, and separately downloaded dataset.

## How to run the project

1. Read [README.md](README.md) for architecture, experiment comparisons, and validated results.
2. Follow [infrastructure/README.md](infrastructure/README.md) to install Docker and the Hadoop/Spark cluster. Windows uses WSL2 Ubuntu; macOS uses Terminal. The portable setup has been syntactically checked but not independently rebuilt on all platforms.
3. Download the Instacart dataset from [Kaggle](https://www.kaggle.com/competitions/instacart-market-basket-analysis/data), extract the six CSVs to `data/instacart/`, and run `bash infrastructure/cluster/upload_data.sh`.
4. Open `http://127.0.0.1:8888/lab` and run the source notebook in order from a fresh Docker-hosted Python kernel. For the interactive demo after previously saving the ETL and model outputs, run the first Spark setup cell, then the Section **6.3** preparation cell once; edit `CART_PRODUCT_IDS` in the next cell and rerun it to display live Top-5 suggestions without retraining. See [the notebook instructions](notebook/README.md#interactive-live-cart-demonstration-section-63).
5. Run the 70 regression tests in the master container:

   ```bash
   docker exec spark-master bash -lc 'cd /home/myuser/myfiles/E-Commerce-Basket-Recommender && python -m pytest tests/ -q'
   ```

## What has already been demonstrated

- 70/70 regression tests passed on the original development cluster.
- A distributed Spark job ran on YARN, and HDFS/YARN service checks passed.
- The saved-artifact notebook finished without execution errors.
- Full-data Hadoop Streaming jobs on **3,214,874** historical training baskets matched FP-Growth on **74 frequent pairs** and **92 one-to-one directional rules**, with **zero mismatches** and pair Jaccard **1.0**.
- The completed ranked recommendation evaluation and threshold comparisons are documented in the main README.

## Notes for reproduction and grading

- The repository/ZIP does **not** include Kaggle's large raw CSVs, downloaded Hadoop/Spark tarballs, Docker images, or a live HDFS filesystem. These are obtained/rebuilt using the infrastructure instructions.
- The executed notebook is an **existing-artifact demonstration of an earlier 16-code-cell version**, not a fresh model-training run. It intentionally does **not** contain the newly added Section 6.3 live-cart outputs or the reordered Module 4/5 sections. Those changes are in the clean 18-code-cell source notebook and require a fresh live execution to demonstrate. For a full rebuild, use the runnable source notebook.
- The professor's requirement to demonstrate execution still applies; preserved notebook outputs do not replace any requested live demonstration.
- The third-party Hadoop/Spark Docker infrastructure is attributed in the repository and the team report should also acknowledge it.
- The academic project report is separately written by the group; generative AI is not used to draft that report under the instructor's direction.
