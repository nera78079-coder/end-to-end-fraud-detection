import psycopg2
from fastapi import FastAPI
from pyspark.ml.classification import LogisticRegressionModel
from pyspark.ml.feature import VectorAssembler, StandardScaler,StringIndexer
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when
from asgiref.sync import sync_to_async
from kafka_consumer_frontend import consumer_frontend
import os
import psycopg2

app = FastAPI()

_id=0

@app.get("/check/transaction")
async def check_transaction():


    conn = psycopg2.connect(
        dbname=os.getenv("DB_NAME", "fraudDetection"),
        user=os.getenv("DB_USER", "fraudDetectionDev"),
        password=os.getenv("DB_PASSWORD", "123"),
        host=os.getenv("DB_HOST", "db"),
        port=os.getenv("DB_PORT", "5432")
    )

    try:

        with conn.cursor() as cursor:

            cursor.execute("""
                CREATE TABLE IF NOT EXISTS fraudDetection (
                    id SERIAL PRIMARY KEY,
                    step INTEGER,
                    type VARCHAR(50),
                    amount FLOAT,
                    nameOrig VARCHAR(100),
                    oldbalanceOrg FLOAT,
                    newbalanceOrig FLOAT,
                    nameDest VARCHAR(100),
                    oldbalanceDest FLOAT,
                    newbalanceDest FLOAT,
                    isFlaggedFraud INTEGER,
                    result INTEGER,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
            """)

        conn.commit()
        print("Table check_transaction_credential is ready.")

    except Exception:
        conn.rollback()
        raise


    data = await sync_to_async(consumer_frontend)()

    data = {
        **data,
        "step": float(data["step"]),
        "amount": float(data["amount"]),
        "oldbalanceOrg": float(data["oldbalanceOrg"]),
        "newbalanceOrig": float(data["newbalanceOrig"]),
        "oldbalanceDest": float(data["oldbalanceDest"]),
        "newbalanceDest": float(data["newbalanceDest"]),
        "isFlaggedFraud": float(data["isFlaggedFraud"]),
    }

    try:
        cursor = conn.cursor()

        query = """
            INSERT INTO fraudDetection (
                step,
                type,
                amount,
                nameOrig,
                oldbalanceOrg,
                newbalanceOrig,
                nameDest,
                oldbalanceDest,
                newbalanceDest,
                isFlaggedFraud,
                result
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            RETURNING id;
        """

        values = (
            data["step"],
            data["type"],
            data["amount"],
            data["nameOrig"],
            data["oldbalanceOrg"],
            data["newbalanceOrig"],
            data["nameDest"],
            data["oldbalanceDest"],
            data["newbalanceDest"],
            data["isFlaggedFraud"],
            None
        )

        cursor.execute(query, values)

        _id = cursor.fetchone()[0]

        conn.commit()

    except Exception as e:
        conn.rollback()
        print("Database error:", e)

    spark = (
        SparkSession.builder
        .appName("fraud")
        .remote(os.getenv("SPARK_CONNECT_URL", "sc://spark:15002"))
        .getOrCreate()
    )

    df = spark.createDataFrame([data])

    df = df.withColumn(
        "nameOrigClass",
        when(col("nameOrig").startswith("C"), "Customer")
        .otherwise("Merchant")
    )

    df = df.withColumn(
        "nameDestClass",
        when(col("nameDest").startswith("C"), "Customer")
        .otherwise("Merchant")
    )
    
    indexer = StringIndexer(
        inputCol="nameDestClass",
        outputCol="nameDestClassEncoded"
)     
    df = indexer.fit(df).transform(df)
    
    indexer = StringIndexer(
        inputCol="nameOrigClass",
        outputCol="nameOrigClassEncoded"
) 
    df = indexer.fit(df).transform(df)

    indexer = StringIndexer(
        inputCol="type",
        outputCol="typeEncoded"
) 

    df = indexer.fit(df).transform(df)

    df = df.drop("nameOrigClass", "nameDestClass","nameOrig","nameDest","type")
    
    col_name=['step', 'amount', 'oldbalanceOrg', 'newbalanceOrig', 'oldbalanceDest',
          'newbalanceDest', 'isFlaggedFraud', 'nameDestClassEncoded',"nameOrigClassEncoded","typeEncoded"]
    
    assembler = VectorAssembler(
        inputCols=col_name,
        outputCol="features"
    )

    df = assembler.transform(df)

    scaler = StandardScaler(
        inputCol="features",
        outputCol="scaledFeatures",
        withMean=True,
        withStd=True,
    )

    df = scaler.fit(df).transform(df)

    model = LogisticRegressionModel.load("/models/logistic_regression_model")

    predictions = model.transform(df)
    
    result = predictions.select("prediction").first()[0]

    cursor.execute(
        """
        UPDATE fraudDetection
        SET result = %s
        WHERE id = %s
        """,
        (float(result), _id)
    )

    conn.commit()

    cursor.close()

    conn.close()


    return {
        "result": "fraud" if result == 1.0 else "not fraud",
    }
