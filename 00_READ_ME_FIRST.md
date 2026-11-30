# CP422 Group 9 — Start Here

**Project:** Collaborative E-Commerce Market Basket Recommender System  
**Course:** CP422 Programming for Big Data · Wilfrid Laurier University

## For the marker: choose the correct notebook

**To inspect recorded outputs and the current interactive live-cart code:**
[submission/CP422_MarketBasket_Executed_Demo.ipynb](submission/CP422_MarketBasket_Executed_Demo.ipynb)

This is the **current 18-code-cell notebook** with Module 4 before Module 5 and Section **6.3 interactive live-cart demonstration**. The ETL, FP-Growth training, and Hadoop rerun switches are set to `False` to reuse previously saved HDFS artifacts. **15 code cells retain outputs** from an earlier verified run where their code matches exactly, and **two additional live-cart cells now contain real outputs** recorded on the working YARN/HDFS cluster (17/18 total). The updated Module 5 data-loading cell is the **one unexecuted cell**. The full reordered notebook has therefore **not** been rerun end-to-end in its current version.

**To rebuild the full project from original Instacart CSV files:**
[notebook/CP422_MarketBasket.ipynb](notebook/CP422_MarketBasket.ipynb)

This is the final **35-cell / 18-code-cell** source notebook. Its four switches (`RUN_ETL`, `RUN_FP_TRAINING`, `RUN_M4_HADOOP`, `RUN_M5_EVALUATION`) are set to `True` for a full rebuild, and its outputs are intentionally blank. Run it in Docker-hosted JupyterLab after setting up HDFS/YARN/Spark and uploading the six raw Instacart CSVs.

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
- The updated 18-code-cell submission demo includes Module 4/5 reordering and Section 6.3, with 17/18 cells displaying saved output. The live-cart cells have real newly captured outputs; the updated Module 5 loading cell remains unexecuted. Previously saved outputs do not imply a fresh full-data retraining or complete top-to-bottom run. For a full rebuild, use the runnable source notebook.
- The professor's requirement to demonstrate execution still applies; preserved notebook outputs do not replace any requested live demonstration.
- The third-party Hadoop/Spark Docker infrastructure is attributed in the repository and the team report should also acknowledge it.
- The academic project report is separately written by the group; generative AI is not used to draft that report under the instructor's direction.
