# Databricks notebook source
# MAGIC %sql
# MAGIC use catalog certification_handson;
# MAGIC use schema default;

# COMMAND ----------

# MAGIC %sql 
# MAGIC --insert into employees (id, name, salary) values (4, 'Jin', 40000);
# MAGIC select * from employees;

# COMMAND ----------

spark.readStream.table('employees').createOrReplaceTempView('emp_stream_view')

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from emp_stream_view

# COMMAND ----------

# DBTITLE 1,Write stream to table (serverless: availableNow)
# Serverless does not support interactive SQL on streaming views or default-trigger streams.
# Process the stream with Trigger.AvailableNow into a Delta table, then query that table.
q = spark.sql('select * from emp_stream_view')
query = (q.writeStream
    .option('checkpointLocation', '/Volumes/certification_handson/bronze/raw_data/_checkpoints/emp_stream_sink')
    .trigger(availableNow=True)
    .toTable('certification_handson.default.emp_stream_sink'))
query.awaitTermination()
display(spark.table('certification_handson.default.emp_stream_sink'))

# COMMAND ----------

# MAGIC %sql
# MAGIC select id, count(*)
# MAGIC from emp_stream_sink
# MAGIC group by id
# MAGIC order by id

# COMMAND ----------

# MAGIC %sql
# MAGIC