from pyspark.sql import SparkSession
import sys

try:
    print("=" * 50)
    print("Starting Spark Session with Unity Catalog...")
    print("=" * 50)
    
    spark = (
        SparkSession.builder
        .appName("SparkSQL-Delta-UnityCatalog")
        .config("spark.sql.warehouse.dir", "/tmp/spark-warehouse")
        .config("spark.driver.memory", "1g")
        .config("spark.executor.memory", "1g")
        .config("spark.sql.adaptive.enabled", "false")
        # Download packages from Maven
        .config("spark.jars.packages", 
                "io.delta:delta-spark_2.12:3.3.2,"
                "io.unitycatalog:unitycatalog-spark_2.12:0.2.1,"
                "com.google.cloud.bigdataoss:gcs-connector:hadoop3-2.2.21")
        # Delta Lake Extension
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        # Unity Catalog Configuration
        .config("spark.sql.catalog.spark_catalog", "io.unitycatalog.spark.UCSingleCatalog")
        .config("spark.sql.catalog.sambhav", "io.unitycatalog.spark.UCSingleCatalog")
        .config("spark.sql.catalog.sambhav.uri", "http://34.44.137.202:8080")
        .config("spark.sql.catalog.sambhav.token", "")
        .config("spark.sql.defaultCatalog", "sambhav")
        # GCS Configuration
        .config("spark.hadoop.fs.gs.impl", "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem")
        .config("spark.hadoop.fs.AbstractFileSystem.gs.impl", "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS")
        .config("spark.hadoop.google.cloud.auth.service.account.enable", "true")
        # Event Log Configuration
        .config("spark.eventLog.enabled", "true")
        .config("spark.eventLog.dir", "gs://sambahv-testing/spark-eventlogs")
        .config("spark.eventLog.compress", "true")
        .config("spark.history.fs.logDirectory", "gs://sambahv-testing/spark-eventlogs")
        # UI Configuration
        .config("spark.ui.retainedStages", "1000")
        .config("spark.ui.retainedJobs", "1000")
        .getOrCreate()
    )
    
    print("Spark Session created successfully!")
    print(f"Spark Version: {spark.version}")
    print(f"Spark Master: {spark.sparkContext.master}")
    print(f"Default Catalog: {spark.sql('SELECT current_catalog()').collect()[0][0]}")
    
    print("=" * 50)
    print("Checking catalogs and schemas...")
    print("=" * 50)
    
    # Show catalogs
    print("Available Catalogs:")
    spark.sql("SHOW CATALOGS").show()
    
    # Show schemas in sambhav catalog
    print("Schemas in sambhav catalog:")
    spark.sql("SHOW SCHEMAS IN sambhav").show()
    
    # Check if sambhav_test schema exists
    print("Tables in sambhav_test:")
    spark.sql("SHOW TABLES IN sambhav.sambhav_test").show()
    
    # Show current data before insert
    print("=" * 50)
    print("Current data in table:")
    print("=" * 50)
    spark.sql("SELECT * FROM sambhav.sambhav_test.users").show(truncate=False)
    
    print("=" * 50)
    print("Inserting data...")
    print("=" * 50)
    
    spark.sql('''
        INSERT INTO sambhav.sambhav_test.users VALUES
        (11, 'Sahaj', 'john@example.com'),
        (12, 'Sambhav', 'alice@example.com')
    ''')
    
    print("=" * 50)
    print("Data inserted successfully!")
    print("=" * 50)
    
    # Verify insertion
    print("Data after insert:")
    spark.sql("SELECT * FROM sambhav.sambhav_test.users").show(truncate=False)
    
    spark.stop()
    print("Spark session stopped successfully!")
    sys.exit(0)
    
except Exception as e:
    print("=" * 50)
    print(f"ERROR: {str(e)}")
    print("=" * 50)
    import traceback
    traceback.print_exc()
    sys.exit(1)