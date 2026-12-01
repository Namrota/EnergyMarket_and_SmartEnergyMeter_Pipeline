# Databricks notebook source
print("Databricks job execution successful!")

spark.sql("SELECT 1 AS connection_test").show()