# HW 4

## MapReduce

### Генерация файла

Файл генерировал программой на Java. Размер сильно не контролировал, получилось чуть боль 200 мб. [Файл](map-reduce/src/main/java/ru/itmo/mapreduce/TaskGenerator.java).
Битых строк быть не должно, разделить между полями - `,`.

### MapReduce джобы

Mapper, Reducer(Combiner) и джоба лежат в [TypeCounter](map-reduce/src/main/java/ru/itmo/mapreduce/TypeCounter.java). Кастомный Writable для подсчета количества и 
суммарного amount в [EventWritable](map-reduce/src/main/java/ru/itmo/mapreduce/EventWritable.java).

### Используемые команды и порядок действий

- Поднимаем hadoop
```bash
docker compose up -d --no-deps namenode datanode1 datanode2 datanode3
```
- Генерируем CSV для задачи с помощью `TaskGenerator`.
- Кладем файл к init скрипту в `map-reduce/init/`.
- Загружаем в hadoop файл
```bash
docker compose up --no-deps init-hdfs                                                                                      
```
- Собираем задачу
```bash
docker compose up build-hadoop
 ```
- Запуск задачи
```bash
docker compose exec namenode hadoop jar /jars/map-reduce-1.0-SNAPSHOT.jar ru.itmo.mapreduce.TypeCounter /input/events.csv /output/no_combiner
```



### Результаты

#### Запуск и разделение

- Запуск
![Старт контейнеров](imgs/hadoop/start.png)

- Разделение по нодам
  ![Разделение](imgs/hadoop/как%20разбился%20файл.png)

#### Выполнение

- Без combiner. В `Map output records` количество такое же как строк в файле, что логично. А в `Reduce input records` то же, 
так как без локальной агрегации все ушло на reducer. 
![Без combiner](imgs/hadoop/without_combiner.png)

- С combiner. В `Map output records` количество такое же как строк в файле, что логично, так как combiner на это не влияет.
А в `Reduce input records` стало сильно меньше, так как данные уже агрегировались combiner'ом.

![С combiner](imgs/hadoop/with_combiner.png)

#### Выключение datanode

- Предположение: глобально ничего не должно сломаться, джоба также должна успешно выполниться, 
только не понятно что будет с репликацией, так будет не 3 как хотим, а 2.

- Остановка

![stop node](imgs/hadoop/stop%20node.png)

- Проверка как файлы разбились. В итоге имеем теперь 2 живые реплики.

![check](imgs/hadoop/2%20data%20nodes.png)
![check](imgs/hadoop/2%20data%20nodes%202.png)

- Выполнение задачи

![run job](imgs/hadoop/2%20data%20nodes%20run%20jpb.png)

- Восстановление

![start node 2](imgs/hadoop/node%202%20start.png)

## Clickhouse

### Создание

![Скрин инициализации](imgs/clickhouse/prep.png)

### Результаты запросов
#### 1
Файл: [Скрипт 1](clickhouse/queries/1.sql)

![Скрипт 1](imgs/clickhouse/1.png)

#### 2
Файл: [Скрипт 2](clickhouse/queries/2.sql)


![Скрипт 1](imgs/clickhouse/2.png)

#### 3
Файл: [Скрипт 3](clickhouse/queries/3.sql)


![Скрипт 1](imgs/clickhouse/3.png)

## Redis

### Реализуемый сценарий

Буду реализовывать rate-limiter на `INCR` + `EXPIRE`.

### Выбор политики вытеснения

- Сначала думал выбрать политику `volatile-ttl`, так как у меня все ключи с TTL должны быть и удалить блокировку, которая скоро закончится, 
когда надо сохранит свежую звучит логично. Но в моей реализации есть проблема в том, что 2 запроса к не атомарные, 
то есть могут создаваться ключи без TTL и при такой политике спокойно жить в Redis вечно.
- В итоге выбрал политику `allkeys-lru`. Она исключит возможность того, что ключи без TTL будут бессмертными. Дополнительно эвристика
удалять в первую очередь самые неиспользуемые имеет смысл, так как мы удалим самый не опасный ключ. 

### Результат

#### Реализация

Реализация [RateLimiter](redis/src/main/java/ru/itmo/ratelimiter/RateLimiter.java). В конструкторе принимает `host` и `port` для запущенного Redis,
а также параметры для ограничений: количество запросов и интервал в секундах. Метод, который говорит нам о том принимаем или отвергаем этот запрос принимает ключ запроса,
по которому его определяем (насколько понимаю этим ключом может быть как название ресурса, так и id пользователя или ip).

Для разных ключей в рамках одного экземпляра `RateLimiter` параметры ограничения одинаковые.

#### Тесты

- Тесты решил написать на JUnit [RateLimiterTest](redis/src/test/java/ru/itmo/ratelimiter/RateLimiterTest.java). Надо отдельно поднять Redis перед запуском тестов. Возможно стоит поменять параметры для клиента, 
если менялся docker-compose файл. К сожалению, параметры клиента пока захардкодил.
```bash
docker compose up redis
```

![redis up](imgs/redis/redisup.png)

- Запуск тестов
```bash
mvn clean install
```

![tests run](imgs/redis/tests.png)

- В тесте `Test_BigConcurrent` производится 10000 запросов к ограничителю. 