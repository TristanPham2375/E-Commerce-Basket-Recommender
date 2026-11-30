# CP422 Group 9 — Start Here

**Project:** Collaborative E-Commerce Market Basket Recommender System  
**Course:** CP422 Programming for Big Data · Wilfrid Laurier University

## For the marker: choose the correct notebook

**1. Updated saved-artifact demonstration (recommended to inspect first):**
[submission/CP422_MarketBasket_Executed_Demo.ipynb](submission/CP422_MarketBasket_Executed_Demo.ipynb)

This is the **current, reordered 18-code-cell notebook** with the Section **6.3 interactive shopping-cart demonstration**. Its rebuild switches for ETL, FP-Growth and Hadoop are set to `False` to reuse previously saved HDFS artifacts. **15 cells retain outputs from the earlier verified run only because their source code matches exactly.** Three cells—the refreshed Module 5 loading cell and both new live-cart code cells—have **no saved outputs yet**. Consequently, this notebook has **not been rerun end-to-end in its current form**. Run those cells against the cluster to regenerate evidence. Old execution counts may be nonsequential after reordering.

**2. Complete historical execution snapshot:**
[submission/CP422_MarketBasket_Historical_Executed.ipynb](submission/CP422_MarketBasket_Historical_Executed.ipynb)

This is the unchanged earlier notebook with saved outputs for **all 16 code cells** and no recorded execution errors. The saved-artifact demonstration loaded previously produced HDFS results and did **not** retrain the entire dataset. It predates the Module 4/5 reordering and the new live-cart feature.

**3. Full source notebook for a clean rebuild:**
[notebook/CP422_MarketBasket.ipynb](notebook/CP422_MarketBasket.ipynb)

This is the final **35-cell / 18-code-cell** source notebook, with Module 4 before Module 5 and Section 6.3 included. Its four switches (`RUN_ETL`, `RUN_FP_TRAINING`, `RUN_M4_HADOOP`, `RUN_M5_EVALUATION`) are set to `True` for a full rebuild and its code outputs are cleared. Run it in Docker-hosted JupyterLab after setting up HDFS/YARN/Spark and uploading the six raw Instacart CSVs.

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
- The updated 18-code-cell submission demo contains the Module 4/5 reordering and Section 6.3, but three changed/new cells have not yet been executed. The fully recorded 16-cell historical notebook is retained separately; neither represents a fresh full-data retraining run. For a full rebuild, use the runnable source notebook.
- The professor's requirement to demonstrate execution still applies; preserved notebook outputs do not replace any requested live demonstration.
- The third-party Hadoop/Spark Docker infrastructure is attributed in the repository and the team report should also acknowledge it.
- The academic project report is separately written by the group; generative AI is not used to draft that report under the instructor's direction.
