# Apache Flink Table API Rehberi

## 📋 İçindekiler
1. [Table API Nedir?](#table-api-nedir)
2. [DataStream API vs Table API](#datastream-api-vs-table-api)
3. [Table API'nin Avantajları](#table-apinin-avantajları)
4. [Mevcut Projenizi Table API'ye Geçirme](#mevcut-projenizi-table-apiye-geçirme)
5. [Kafka ile Table API Kullanımı](#kafka-ile-table-api-kullanımı)
6. [Join Streams Özelliği](#join-streams-özelliği)
7. [Pratik Örnekler](#pratik-örnekler)
8. [Mermaid Diyagramları](#mermaid-diyagramları)

---

## 🎯 Table API Nedir?

**Flink Table API**, Apache Flink'in sunduğu **unified (birleşik) relational API**'sidir. Bu API, hem **stream** hem de **batch** işlemleri için aynı sorgu yapısını kullanmanızı sağlar.

### 🔑 Temel Özellikler

- **Language-Integrated**: Java, Scala ve Python'da doğrudan kod içinde kullanılabilir
- **SQL-like**: SQL'e benzer syntax ama daha güçlü
- **Stream & Batch**: Aynı kod hem stream hem batch için çalışır
- **IDE Desteği**: Otomatik tamamlama ve syntax kontrolü
- **Type Safety**: Derleme zamanında tip kontrolü

### 🤔 Table API Gerçekten SQL Storage mı?

**HAYIR!** Table API bir SQL storage değil, **abstraction layer**'dır. İşte farklar:

| Özellik | SQL Storage | Flink Table API |
|---------|-------------|-----------------|
| **Veri Saklama** | Kalıcı veri saklar | Geçici işlem katmanı |
| **Amaç** | Veri depolama | Veri işleme |
| **Çalışma Şekli** | Disk tabanlı | Memory + Stream tabanlı |
| **Sorgu** | Statik | Dinamik stream processing |

---

## ⚖️ DataStream API vs Table API

### DataStream API (Mevcut Kullandığınız)
```java
// Düşük seviye, imperative programming
DataStream<Order> orders = env.addSource(kafkaSource);
DataStream<Customer> customers = env.addSource(customerSource);

DataStream<EnrichedOrder> enriched = orders
    .keyBy(Order::getCustomerId)
    .connect(customers.keyBy(Customer::getId))
    .process(new CoProcessFunction<Order, Customer, EnrichedOrder>() {
        // Manuel join logic
    });
```

### Table API (Yeni Yaklaşım)
```java
// Yüksek seviye, declarative programming
Table ordersTable = tableEnv.fromDataStream(orders);
Table customersTable = tableEnv.fromDataStream(customers);

Table enrichedTable = ordersTable
    .join(customersTable)
    .where($("customerId").isEqual($("id")))
    .select($("orderId"), $("customerName"), $("amount"));
```

---

## 🚀 Table API'nin Avantajları

### 1. **Daha Az Kod**
- Join işlemleri tek satırda
- Otomatik optimizasyon
- Daha az boilerplate kod

### 2. **Daha İyi Performans**
- Flink'in query optimizer'ı kullanır
- Otomatik join stratejisi seçimi
- Memory optimizasyonu

### 3. **Daha Kolay Debug**
- SQL-like syntax
- Daha okunabilir kod
- Daha az hata riski

### 4. **Esneklik**
- DataStream API ile karışık kullanım
- SQL ile birlikte kullanım
- Streaming ve batch aynı kod

---

## 🔄 Mevcut Projenizi Table API'ye Geçirme

### Adım 1: Dependencies Ekleme

```xml
<!-- Maven -->
<dependency>
    <groupId>org.apache.flink</groupId>
    <artifactId>flink-table-api-java-bridge_2.12</artifactId>
    <version>1.20.0</version>
    <scope>provided</scope>
</dependency>
```

### Adım 2: Environment Setup

```java
// Eski DataStream API
StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

// Yeni Table API + DataStream Bridge
StreamTableEnvironment tableEnv = StreamTableEnvironment.create(env);
```

### Adım 3: DataStream'den Table'a Dönüşüm

```java
// Kafka'dan gelen DataStream'ler
DataStream<Order> ordersStream = env.addSource(kafkaOrderSource);
DataStream<Customer> customersStream = env.addSource(kafkaCustomerSource);

// Table'a dönüştürme
Table ordersTable = tableEnv.fromDataStream(ordersStream);
Table customersTable = tableEnv.fromDataStream(customersStream);
```

### Adım 4: Join İşlemi

```java
// Eski yöntem (DataStream API)
// 50+ satır kod...

// Yeni yöntem (Table API)
Table joinedTable = ordersTable
    .join(customersTable)
    .where($("customerId").isEqual($("id")))
    .select(
        $("orderId"),
        $("customerName"),
        $("amount"),
        $("orderTime")
    );
```

### Adım 5: Table'dan DataStream'e Geri Dönüşüm

```java
// Table'ı DataStream'e çevirme
DataStream<EnrichedOrder> resultStream = tableEnv
    .toDataStream(joinedTable, EnrichedOrder.class);

// Kafka'ya gönderme
resultStream.addSink(kafkaSink);
```

---

## 🔗 Kafka ile Table API Kullanımı

### Kafka Connector ile Table API

```java
// Kafka table tanımlama
tableEnv.executeSql(
    "CREATE TABLE orders (" +
    "  orderId STRING," +
    "  customerId STRING," +
    "  amount DOUBLE," +
    "  orderTime TIMESTAMP(3)," +
    "  WATERMARK FOR orderTime AS orderTime - INTERVAL '5' SECOND" +
    ") WITH (" +
    "  'connector' = 'kafka'," +
    "  'topic' = 'orders'," +
    "  'properties.bootstrap.servers' = 'localhost:9092'," +
    "  'format' = 'json'" +
    ")"
);

// SQL ile sorgulama
Table result = tableEnv.sqlQuery(
    "SELECT customerId, SUM(amount) as totalAmount " +
    "FROM orders " +
    "GROUP BY customerId, TUMBLE(orderTime, INTERVAL '1' MINUTE)"
);
```

---

## 🔗 Join Streams Özelliği

### DataStream API'deki Join vs Table API'deki Join

#### DataStream API (Mevcut)
```java
// Manuel join implementasyonu
orders.keyBy(Order::getCustomerId)
    .connect(customers.keyBy(Customer::getId))
    .process(new CoProcessFunction<Order, Customer, EnrichedOrder>() {
        private ValueState<Customer> customerState;
        
        @Override
        public void processElement1(Order order, Context ctx, Collector<EnrichedOrder> out) {
            Customer customer = customerState.value();
            if (customer != null) {
                out.collect(new EnrichedOrder(order, customer));
            }
        }
        
        @Override
        public void processElement2(Customer customer, Context ctx, Collector<EnrichedOrder> out) {
            customerState.update(customer);
        }
    });
```

#### Table API (Yeni)
```java
// Otomatik join optimizasyonu
Table joined = ordersTable
    .join(customersTable)
    .where($("customerId").isEqual($("id")))
    .select($("orderId"), $("customerName"), $("amount"));
```

### Join Türleri

#### 1. **Inner Join**
```java
Table innerJoined = table1.join(table2)
    .where($("key1").isEqual($("key2")));
```

#### 2. **Left Join**
```java
Table leftJoined = table1.leftOuterJoin(table2)
    .where($("key1").isEqual($("key2")));
```

#### 3. **Temporal Join (Zaman Bazlı)**
```java
Table temporalJoined = ordersTable
    .join(customersTable)
    .where($("customerId").isEqual($("id"))
        .and($("orderTime").isGreaterOrEqual($("validFrom")))
        .and($("orderTime").isLess($("validTo"))));
```

---

## 💡 Pratik Örnekler

### Örnek 1: Basit Kafka Stream Processing

```java
public class KafkaTableAPIExample {
    public static void main(String[] args) throws Exception {
        // Environment setup
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        StreamTableEnvironment tableEnv = StreamTableEnvironment.create(env);
        
        // Kafka source'ları
        KafkaSource<Order> orderSource = KafkaSource.<Order>builder()
            .setBootstrapServers("localhost:9092")
            .setTopics("orders")
            .setValueOnlyDeserializer(new OrderDeserializer())
            .build();
            
        KafkaSource<Customer> customerSource = KafkaSource.<Customer>builder()
            .setBootstrapServers("localhost:9092")
            .setTopics("customers")
            .setValueOnlyDeserializer(new CustomerDeserializer())
            .build();
        
        // DataStream'leri oluştur
        DataStream<Order> orders = env.fromSource(orderSource, WatermarkStrategy.noWatermarks(), "Orders");
        DataStream<Customer> customers = env.fromSource(customerSource, WatermarkStrategy.noWatermarks(), "Customers");
        
        // Table'a dönüştür
        Table ordersTable = tableEnv.fromDataStream(orders);
        Table customersTable = tableEnv.fromDataStream(customers);
        
        // Join işlemi
        Table enrichedOrders = ordersTable
            .join(customersTable)
            .where($("customerId").isEqual($("id")))
            .select(
                $("orderId"),
                $("customerName"),
                $("amount"),
                $("orderTime")
            );
        
        // Sonucu DataStream'e çevir
        DataStream<EnrichedOrder> result = tableEnv
            .toDataStream(enrichedOrders, EnrichedOrder.class);
        
        // Kafka'ya gönder
        KafkaSink<EnrichedOrder> sink = KafkaSink.<EnrichedOrder>builder()
            .setBootstrapServers("localhost:9092")
            .setRecordSerializer(new EnrichedOrderSerializer("enriched-orders"))
            .build();
            
        result.sinkTo(sink);
        
        env.execute("Kafka Table API Example");
    }
}
```

### Örnek 2: Windowed Aggregation

```java
// 5 dakikalık window'da müşteri bazında toplam sipariş tutarı
Table windowedResult = ordersTable
    .window(Tumble.over(lit(5).minutes()).on($("orderTime")).as("w"))
    .groupBy($("customerId"), $("w"))
    .select(
        $("customerId"),
        $("w").start().as("windowStart"),
        $("amount").sum().as("totalAmount")
    );
```

---

## 📊 Mermaid Diyagramları

### Flink Table API Mimarisi

```mermaid
graph TB
    A[Kafka Topics] --> B[DataStream API]
    A --> C[Table API]
    
    B --> D[Stream Processing]
    C --> E[Table Processing]
    
    D --> F[Manual Join Logic]
    E --> G[Automatic Join Optimization]
    
    F --> H[Kafka Sink]
    G --> H
    
    subgraph "Table API Benefits"
        I[Less Code]
        J[Better Performance]
        K[SQL-like Syntax]
        L[Type Safety]
    end
    
    E --> I
    E --> J
    E --> K
    E --> L
```

### DataStream vs Table API Karşılaştırması

```mermaid
graph LR
    subgraph "DataStream API"
        A1[Kafka Source] --> A2[Manual Join]
        A2 --> A3[Custom Logic]
        A3 --> A4[Kafka Sink]
    end
    
    subgraph "Table API"
        B1[Kafka Source] --> B2[Table Conversion]
        B2 --> B3[Declarative Join]
        B3 --> B4[Optimized Execution]
        B4 --> B5[Kafka Sink]
    end
    
    style A2 fill:#ff9999
    style B3 fill:#99ff99
```

### Join Streams İşlemi

```mermaid
sequenceDiagram
    participant K1 as Kafka Topic 1
    participant K2 as Kafka Topic 2
    participant DS as DataStream
    participant T as Table API
    participant J as Join Engine
    participant O as Optimizer
    participant S as Kafka Sink
    
    K1->>DS: Orders Stream
    K2->>DS: Customers Stream
    DS->>T: Convert to Tables
    T->>J: Join Request
    J->>O: Optimize Join Strategy
    O->>J: Optimized Plan
    J->>T: Join Result
    T->>DS: Convert to DataStream
    DS->>S: Send to Kafka
```

---

## 🎯 Sonuç ve Öneriler

### Mevcut Projenizi Geçirebilir misiniz?

**EVET!** Mevcut DataStream API projenizi Table API'ye geçirebilirsiniz. İşte neden:

1. **Uyumluluk**: Table API, DataStream API ile tam uyumlu
2. **Kademeli Geçiş**: Tüm projeyi birden değiştirmek zorunda değilsiniz
3. **Aynı Kafka Connector'ları**: Mevcut Kafka setup'ınızı kullanabilirsiniz
4. **Join Streams**: Table API'de join işlemleri çok daha kolay

### Geçiş Stratejisi

1. **Pilot Proje**: Küçük bir join işlemini Table API'ye taşıyın
2. **Performans Testi**: Karşılaştırmalı test yapın
3. **Kademeli Geçiş**: Başarılı olan kısımları genişletin
4. **Hibrit Yaklaşım**: Her iki API'yi birlikte kullanın

### Table API'nin Gerçek Doğası

Table API **ne bir SQL storage ne de sadece bir abstraction**'dır. O:

- **Unified Processing Layer**: Stream ve batch için tek API
- **Optimization Engine**: Otomatik query optimizasyonu
- **Declarative Interface**: Ne yapılacağını söyleyin, nasıl yapılacağını Flink düşünsün
- **Bridge Technology**: DataStream API ile SQL arasında köprü

Bu doküman ile Table API'nin gücünü anlayabilir ve mevcut projenizi başarıyla geçirebilirsiniz! 🚀 