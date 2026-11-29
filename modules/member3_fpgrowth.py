# ==============================================================================
# MLLib FP Growth Recommendation Model
# ==============================================================================
# AI Attribution: Google, Gemini, November 29, 2026, this project chat
# Assistance: Gemini was used to help structure the FP Growth pipeline, verify MYLIB syntax, and debugging. 
# This model uses FP-Growth Algorithm to look at transaction baskets and generate association rules for 
# recommending products based on what the user has in their cart.
# ==============================================================================

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.storagelevel import StorageLevel
from pyspark.ml.fpm import FPGrowth
import time

# HDFS paths for trasnaction baskets and model results
spark = SparkSession.builder.appName("FPGrowth_Model").getOrCreate()


INPUT_BASKETS = "hdfs:///user/hadoop/cp422/processed/transaction_baskets.parquet"
OUTPUT_ITEMSETS = "hdfs:///user/hadoop/cp422/models/frequent_itemsets.parquet"
OUTPUT_RULES = "hdfs:///user/hadoop/cp422/models/association_rules.parquet"
OUTPUT_READY_RULES = "hdfs:///user/hadoop/cp422/models/recommendation_ready_rules.parquet"
OUTPUT_PREDICTIONS = "hdfs:///user/hadoop/cp422/models/recommendation_predictions.parquet"
OUTPUT_SAMPLE_RECOMMENDATIONS = "hdfs:///user/hadoop/cp422/models/sample_recommendations.parquet"
OUTPUT_TUNING_RESULTS = "hdfs:///user/hadoop/cp422/models/parameter_tuning_results.parquet"

# Hyperparameters 
MIN_SUPPORT = 0.01
MIN_CONFIDENCE = 0.30
NUM_PARTITIONS = 4
RUN_PARAMETER_TUNING = True
PARAMETER_CONFIGS = [(0.005, 0.30), (0.010, 0.30), (0.020, 0.30), (0.010, 0.40)]

# Load transaction basket from HDFS
df_baskets = spark.read.parquet(INPUT_BASKETS)

# Clean up the transaction array (Product IDs are stored as strings; duplicate & null values are removed)
df_baskets = (
    df_baskets
    .withColumn("items", F.expr("array_distinct(filter(transform(items, x -> cast(x as string)), x -> x IS NOT NULL))"))
    .filter(F.size(F.col("items")) > 0)
    .persist(StorageLevel.MEMORY_AND_DISK) # Avoid reading data from HDFS again but caching it 
)

# Count number of valid baskets 
count_baskets = df_baskets.count()

print(f"Transaction Basket Count: {count_baskets}")

df_baskets.select("items").show(5, truncate = False)

if count_baskets == 0:
    raise ValueError("No baskets found.")

# FP Growth experiments
results = []
baseline_model = None
baseline_training_time = None

if RUN_PARAMETER_TUNING:
    for support, confidence in PARAMETER_CONFIGS:

        # Start timing for each experiment 
        experiment_start = time.perf_counter()

        # Creates and Trains the FP growth model using current parameters
        experiment = FPGrowth(
            itemsCol="items", 
            minSupport=support, 
            minConfidence=confidence, 
            numPartitions=NUM_PARTITIONS
            )
        experiment_model = experiment.fit(df_baskets)

        # Counts frequent itemssets and assocaiton 
        itemset_count = experiment_model.freqItemsets.count()
        rule_count = experiment_model.associationRules.count()

        # Counts total time for training
        experiment_time = time.perf_counter() - experiment_start

        # Record results
        results.append({
            "minSupport": float(support), "minConfidence": float(confidence), "numPartitions": int(NUM_PARTITIONS),
            "frequentItemsets": int(itemset_count), "associationRules": int(rule_count), "trainingAndExtractionTime": float(experiment_time)
        })
        print(f"Frequent itemsets: {itemset_count} | Association rules: {rule_count} | Time: {experiment_time:.2f}s")

        # Save the model model
        if support == MIN_SUPPORT and confidence == MIN_CONFIDENCE:
            baseline_model = experiment_model
            baseline_training_time = experiment_time
   
    # Display and save results to HDFS
    tuning_df = spark.createDataFrame(results)
    tuning_df.orderBy("minSupport", "minConfidence").show(truncate=False)
    tuning_df.write.mode("overwrite").parquet(OUTPUT_TUNING_RESULTS)
    print(f"Results saved to: {OUTPUT_TUNING_RESULTS}")

    
# Training the FP Growth model (reuse's baseline model if trained already, otherwise train a new model)
if baseline_model is not None:
    model = baseline_model
    final_training_time = baseline_training_time
else:
    final_start_time = time.perf_counter()
    fp_growth = FPGrowth(itemsCol="items", minSupport=MIN_SUPPORT, minConfidence=MIN_CONFIDENCE, numPartitions=NUM_PARTITIONS)
    model = fp_growth.fit(df_baskets) # trains model
    final_training_time = time.perf_counter() - final_start_time # calculates time took to train

# Get & cache frequent itemsets and association rules
frequent_itemsets = model.freqItemsets.persist(StorageLevel.MEMORY_AND_DISK)
association_rules = model.associationRules.persist(StorageLevel.MEMORY_AND_DISK)

itemset_count = frequent_itemsets.count()
rule_count = association_rules.count()

# Prepare association rules for recommendations
recommendation_ready_rules = association_rules.select(
    F.col("antecedent"),
    F.col("consequent"),
    F.col("support"),
    F.col("confidence"),
    F.col("lift")
    )

# Show the top 10 rules 
recommendation_ready_rules.orderBy(
    F.desc("confidence"),
    F.desc("lift")
).show(10, truncate=False)

# Predictions for transaction baskets
prediction_start_time = time.perf_counter()

recommendation_predictions = (
    model.transform(df_baskets)
    .withColumn(
        "prediction_count",
        F.size(F.col("prediction"))
    )
    .persist(StorageLevel.MEMORY_AND_DISK)
)

# Counts all baskets processed 
prediction_count = recommendation_predictions.count()

# Counts how many baskets received at least 1 recommendation
nonempty_predictions = recommendation_predictions.filter(
    F.col("prediction_count") > 0
).count()

prediction_time = time.perf_counter() - prediction_start_time

print(f"Total baskets processed: {prediction_count}")
print(f"Baskets with recommendations: {nonempty_predictions}")
print(f"Prediction time: {prediction_time:.2f} seconds")

recommendation_predictions.filter(
    F.col("prediction_count") > 0
).select(
    "items", "prediction", "prediction_count"
).show(10, truncate=False)

# Live recommendation using a sample cart
sample_row = (
    recommendation_predictions
    .filter(F.col("prediction_count") > 0)
    .select("items")
    .first()
)

# Checks if model generated a recommendation 
if sample_row is None:
    print("No baskets received recommendations.")
    sample_recommendations = None

else:
    # Get products in the basket 
    sample_items = sample_row["items"]
    # Convert to spark sql array
    sample_cart = F.array(
        *[F.lit(item) for item in sample_items]
    )

    print("Sample basket:", sample_items)

    sample_recommendations = (
        recommendation_ready_rules
        # Remove products from recommendation that are already in the cart
        .withColumn(
            "recommended_items",
            F.array_except(F.col("consequent"), sample_cart)
        )
        # Keep rules where basket contains every product in antecedent 
        .filter(
            F.size(
                F.array_except(F.col("antecedent"), sample_cart)
            ) == 0
        )

        # Removes rules that dont recommend new products
        .filter(
            F.size(F.col("recommended_items")) > 0
        )

        # Keeps original basket to see which products triggered the rule
        .withColumn("sample_cart", sample_cart)
        .select(
            "sample_cart",
            "antecedent",
            "recommended_items",
            "support",
            "confidence",
            "lift"
        )
        .orderBy(
            F.desc("confidence"),
            F.desc("lift"),
            F.desc("support")
        )
    )

    sample_recommendations.show(10, truncate=False)

if sample_recommendations is not None:
    sample_recommendation_count = sample_recommendations.count()
    print(f"Sample recommendations found: {sample_recommendation_count}")
else:
    sample_recommendation_count = 0
    print("Sample recommendations found: 0")

# Write tables to HDFS
frequent_itemsets.write.mode("overwrite").parquet(OUTPUT_ITEMSETS)
association_rules.write.mode("overwrite").parquet(OUTPUT_RULES)
recommendation_ready_rules.write.mode("overwrite").parquet(OUTPUT_READY_RULES)
recommendation_predictions.write.mode("overwrite").parquet(OUTPUT_PREDICTIONS)
if sample_recommendations is not None:
    sample_recommendations.write.mode("overwrite").parquet(
        OUTPUT_SAMPLE_RECOMMENDATIONS
    )
    
# Release memory 
frequent_itemsets.unpersist()
association_rules.unpersist()
recommendation_predictions.unpersist()
df_baskets.unpersist()