#!/bin/bash
set -e

hdfs dfsadmin -safemode wait

while [ $(hdfs dfsadmin -report | grep "Live datanodes" | awk '{print $3}' | tr -d '():') -lt 3 ]; do
  echo "Ждем подключения всех 3 DataNode..."
  sleep 2
done

hdfs dfs -mkdir -p /input
hdfs dfs -put -f /init/events.csv /input/events.csv

echo "Загрузка завершена!"
