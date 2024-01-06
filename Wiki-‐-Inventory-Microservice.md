Welcome to the InventoryMicro wiki!

# Microservice Architecture using Kafka using .net core API

Inventory Stock management application api for update/ delete stock of product.  To publish event through inventory api call actions, background service to perform backend logic update/delete of products stock from consumer event in the kafka broker message queue. 

## Architecture :  

![image](https://github.com/jayamoorthi/InventoryMicro/assets/41425769/daadfb99-c4ee-419e-a2cc-7123cfb7c188)

 
 
To practical implementation following items need to Installation in your system. 

* 	Visual Studio 2022 
* 	.NET 6
* 	ASP NET 6.0 Runtime
* 	SqlServer Database
* 	Apache Kafka 
* 	Java Runtime Environment (JRE)
* 	Docker Desktop

You can download these are tools from the following sources: 

Visual Studio 2022: [Download Visual Studio Tools — Install Free for Windows, Mac, Linux (microsoft.com)](https://visualstudio.microsoft.com/downloads/)
Apache Kafka: [Download Apache Kafka](https://kafka.apache.org/downloads)
JRE: [Download Java for Windows](https://www.java.com/en/download/)

Let’s Open Visual Studio 2022

Create a new .net core Api projects along with Domain and Infrastructure Class Library project also for inventory maintains stocks. 

![image](https://github.com/jayamoorthi/InventoryMicro/assets/41425769/92ee8c30-f16e-4e7f-8891-2a42f320b2f2)

  
Local Environment setup for application development and running dependent images ( Kafka, Sql server, Zoopkeeper and KafkadropUI ) pull from Registry containers.    

Kafka Publisher/Consumer and Db Connection string configuration in the appsettings for Inventory.API & OutBox project.
![image](https://github.com/jayamoorthi/InventoryMicro/assets/41425769/fb52baa3-7fa6-4bdf-9545-931330dd14d6)

 
### Appsettings.Json 

`"Kafka": {`
    `"BootstrapServers": "localhost:9092",`
    `"Topic": "InventoryStock",`
    `"GroupId" : "InventoryStockConsumerGroup"`
  `},`
  `"ConnectionStrings": {`
    `"TestDb": "Data Source=localhost,1433;Initial Catalog=InventoryDb;User Id=SA;Password=Moorthi@16;Integrated Security=false;TrustServerCertificate=True;MultipleActiveResultSets=true;Encrypt=True"`
  `}`

### Docker-compose.yml: 

 
![image](https://github.com/jayamoorthi/InventoryMicro/assets/41425769/dcbcfa71-5ec4-49e8-b558-a7d67e2566f5)

`version: '3'`
`services:`
  `zookeeper:`
    `image: confluentinc/cp-zookeeper:latest`
    `networks: `
      `- broker-kafka`
    `environment:`
      `ZOOKEEPER_CLIENT_PORT: 2181`
      `ZOOKEEPER_TICK_TIME: 2000`
  `kafka:`
    `image: confluentinc/cp-kafka:latest`
    `networks: `
      `- broker-kafka`
    `depends_on:`
      `- zookeeper`
    `ports:`
      `- 9092:9092`
    `environment:`
      `KAFKA_BROKER_ID: 1`
      `KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181`
      `KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:29092,PLAINTEXT_HOST://localhost:9092`
      `KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT`
      `KAFKA_INTER_BROKER_LISTENER_NAME: PLAINTEXT`
      `KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1`
  `kafdrop:`
    `image: obsidiandynamics/kafdrop:latest`
    `networks: `
      `- broker-kafka`
    `depends_on:`
      `- kafka`
    `ports:`
      `- 19000:9000`
    `environment:`
      `KAFKA_BROKERCONNECT: kafka:29092`
  `mysql:`
    `image: mysql/mysql-server`
    `volumes:`
      `- db-data:/var/lib/mysql`
    `environment:`
      `MYSQL_ROOT_PASSWORD: root`
      `MYSQL_DATABASE: mydb`
      `MYSQL_USER: admin`
      `MYSQL_PASSWORD: admin`
    `ports:`
      `- "3306:3306"`
  `sqlserver:`
    `image: mcr.microsoft.com/mssql/server`
    `environment:`
      `- ACCEPT_EULA=Y`
      `- SA_PASSWORD=Moorthi@16`
    `ports:`
      `- "1433:1433"`
    `volumes:`
      `- C:\Users\91978\Owen\DockerVolumes\sqlserver:/var/opt/mssql/data `

`volumes:`
  `db-data:`
`networks: `
  `broker-kafka:`
    `driver: bridge  `

********

### Open Command window and go to root path of the project directory and run the command :  

**> docker-compose up -d **

![image](https://github.com/jayamoorthi/InventoryMicro/assets/41425769/65deb2ad-d070-419d-b8c9-1e03163dec39)

 
then all the dependent container images started successfully. 
Then now, go to the docker desktop, see it’s running.

![image](https://github.com/jayamoorthi/InventoryMicro/assets/41425769/f17dd02b-7829-4f2e-ad56-f0db2ef3c184)



 

Add Models Folder and create InventoryStockRequest.cs model class for api request.
### InventoryStockRequest.cs:

![image](https://github.com/jayamoorthi/InventoryMicro/assets/41425769/e3db4b30-ccf2-4aaa-9279-e2cb29de4b01)


   ` public class InventoryStockRequest`
    `{`
        `public int Id { get; set; }`
        `public string ProductId { get; set; }`
        `public int Quantity { get; set; }`
        `public decimal Price { get; set; }`
    `}`
    
### InventoryController.cs : 

Add a new api InventoryController.cs for the inventory stocks 

<img width="739" alt="image" src="https://github.com/jayamoorthi/InventoryMicro/assets/41425769/7c6fbb94-b36c-49dd-87dc-94a85cefe3b1">


` [Route("api/[controller]")]`
    `[ApiController]`
    `public class InventoryController : ControllerBase`
    `{`
        `private readonly ProducerService _producerService;`
        `private readonly IConfiguration _configuration;`

        `public InventoryController(ProducerService producerService, IConfiguration configuration)`
        `{`
            `_producerService = producerService;`
            `_configuration = configuration;`
        `}`


        `[HttpPost]`
        `public async Task<IActionResult> InventoryStcok([FromBody] InventoryStockRequest request)`
        `{`
            `var message = JsonSerializer.Serialize(request);`
            `var topic = _configuration["Kafka:Topic"];`
            `await _producerService.ProduceAsync(topic, message);`

            `return Ok("Inventory Updated Successfully...");`
        `}`
    `}`


### Domain Models in Domain Project


<img width="926" alt="image" src="https://github.com/jayamoorthi/InventoryMicro/assets/41425769/67387e21-536c-4611-b40b-02d41ba1ffc1">

### BaseEntity.cs

`public class BaseEntity`
    `{`
        `public int Id { get; set; }`
    `}`


### InventoryStock.cs : 

`public class InventoryStock : BaseEntity`
    `{`
        `public string ProductId { get; set; }`
        `public int Quantity { get; set; }`
        `public decimal Price { get; set; }`
        `public DateTimeOffset CreatedAt { get; set; } = DateTimeOffset.Now;`
        `public DateTimeOffset UpdatedAt { get; set; } = DateTimeOffset.Now;`
    `}`


   EntityTypeConfiguration using Fluent Validation in Infrastructure Project

  ### InventoryStockEntityConfiguration.cs : 

  `public class InventoryStockEntityConfiguration : IEntityTypeConfiguration<InventoryStock>`
    `{`
        `public void Configure(EntityTypeBuilder<InventoryStock> builder)`
        `{`
            `builder.HasKey(x => x.Id);`
            `builder.Property(x => x.Id).IsRequired();`
            `builder.Property(x=> x.ProductId).IsRequired();`
            `builder.Property(x=> x.Price).IsRequired();`
            `builder.Property(x=> x.Quantity).IsRequired();`
            `builder.Property(x => x.CreatedAt);`
            `builder.Property(x => x.UpdatedAt);`
        `}`
    `}`


Add Interfaces and Services folder for abstraction layer accessing through DI in application
InventoryDbContext.cs class to inherit base dbcontext from EntityFrameworkCore library. 






   ` public class InventoryDbContext : DbContext`
    `{`
        `public InventoryDbContext(DbContextOptions<InventoryDbContext> options) :base(options)`
        `{`

        `}`

        `protected override void OnModelCreating(ModelBuilder modelBuilder)`
        `{`
            `modelBuilder.ApplyConfiguration(new SellingEntityConfiguration());`
            `modelBuilder.ApplyConfiguration(new InventoryStockEntityConfiguration());`
        `}`

        `public DbSet<InventoryStock> InventoryStock { get; set; }`

        `public DbSet<Selling> Selling { get; set; }`
    `}`


## EF core DB Migration using PMC 

### >  Add-Migration Init
 
 
![image](https://github.com/jayamoorthi/InventoryMicro/assets/41425769/edf4f745-58e2-40ff-979c-76215e50366f)

![image](https://github.com/jayamoorthi/InventoryMicro/assets/41425769/427ad4e3-da17-4909-9307-301c609fdbf9)

After successfully migration generated and Update-Database command to save change in the Local DB.
 
![image](https://github.com/jayamoorthi/InventoryMicro/assets/41425769/4cdbb2a9-2e7a-4ca6-abb5-9ba6e9cae526)


## OutBox :

BackgroundService running for consumer receiving message from kafka broker queue. 

## Implement background job service for consumer:## 

   We need to implement from BackgroundService class in BackgroundConsumerService.cs class
 
![image](https://github.com/jayamoorthi/InventoryMicro/assets/41425769/e203800e-8d1a-4f30-8dc1-c37ff7046625)

### BackgroundConsumerService.cs:

` public class BackgroundConsumerService : BackgroundService`
    `{`
        `private readonly IConfiguration _configuration;`
        `private readonly ILogger<BackgroundConsumerService> _logger;`
        `private readonly IConsumer<Ignore, string> _consumer;`
        `private readonly IServiceScopeFactory _serviceScopeFactory;`

        `public BackgroundConsumerService(IConfiguration configuration, ILogger<BackgroundConsumerService> logger,`
             `IServiceScopeFactory serviceScopeFactory)`
            
        `{`
            `_configuration = configuration;`
            `_logger = logger;`
            `_serviceScopeFactory= serviceScopeFactory;`
            `var consumerConfig = new ConsumerConfig`
            `{`
                `BootstrapServers = _configuration["Kafka:BootstrapServers"],`
                `GroupId = _configuration["Kafka:GroupId"],`
                `AutoOffsetReset = AutoOffsetReset.Earliest`
            `};`
            `_consumer = new ConsumerBuilder<Ignore,string>(consumerConfig).Build();`

        `}`
        `protected override async Task ExecuteAsync(CancellationToken stoppingToken)`
        `{`
            `var topic = _configuration["Kafka:Topic"];`
            `_consumer.Subscribe(topic);`
          `//  _logger.LogInformation($"event Topic:{_consumer.Name}");`
            `while (!stoppingToken.IsCancellationRequested)`
            `{`
                `await ProcessKafkaMessage(stoppingToken);`
                `Task.Delay(TimeSpan.FromMinutes(1), stoppingToken);`
            `}`

            `_consumer.Close();`
        `}`

        `public async Task ProcessKafkaMessage(CancellationToken stoppingToken)`
        `{`
            `try`
            `{`
                `var consumeResult = _consumer.Consume(stoppingToken);`
                `var message = consumeResult.Message.Value;`
                `using (var scope = _serviceScopeFactory.CreateScope())`
                `{`
                    `InventoryStock inventoryStock = JsonSerializer.Deserialize<InventoryStock>(message);`
                    `var inventoryService = scope.ServiceProvider.GetRequiredService<IInventoryService>();`
                    `await inventoryService.SaveInventoryStockAsync(inventoryStock);`
                `}`

                `//`
                `_logger.LogInformation($"Received inventory update: {message}");`
            `}`
            `catch (Exception ex)`
            `{`
                `_logger.LogError($"Error processing Kafka message: {ex.Message}");`
            `}`
        `}`

    `}`
Configure DI services in the Program.cs file for AddHostedService<>() method. 
 
![image](https://github.com/jayamoorthi/InventoryMicro/assets/41425769/fb42f7a0-c669-417f-98a6-58f7dc8767ab)


Before application running, we have to set startup multiple projects as API and OutBox console app. 
While Right click application and click Set Startup project option and click multiple startup projects Radio button  and set action as Start for those two (Inventory PAI & OutBox project) then click apply and Ok button. 

![image](https://github.com/jayamoorthi/InventoryMicro/assets/41425769/df0e9510-bef8-47e2-8e5a-8435e4252e00)

### Appliction Running :  

Swagger ui page loading for API documentation and  Outbox Command window for background job.
 
 
![image](https://github.com/jayamoorthi/InventoryMicro/assets/41425769/9ff13bd4-5b40-4aed-b1e2-ae0c723f27d8)

![image](https://github.com/jayamoorthi/InventoryMicro/assets/41425769/3712c7ca-e0f3-41dc-b749-dfb8022d40e1)


Request Payload: 
{
  "id": 0,
  "productId": "Lenova Laptop",
  "quantity": 10,
  "price": 1000000
}
 

 
![image](https://github.com/jayamoorthi/InventoryMicro/assets/41425769/988cce83-6eda-4e8d-94d5-77f837215536)

![image](https://github.com/jayamoorthi/InventoryMicro/assets/41425769/45957289-8af9-4721-aad3-75d6276fbc45)

Open KafkaDrop : [Kafdrop: Broker List](http://localhost:19000/)

![image](https://github.com/jayamoorthi/InventoryMicro/assets/41425769/c22c8881-d3be-47eb-b81a-6211e2a0a722)


 
Now, InventoryStock topic has one message in the Kefka broker queue. Also, we can able to open and see that message in the queue while click on that topic. 

 
![image](https://github.com/jayamoorthi/InventoryMicro/assets/41425769/9a07cc59-065a-488b-b1b1-dd08b7d39f48)


![image](https://github.com/jayamoorthi/InventoryMicro/assets/41425769/d5093651-0a8b-42d8-969b-b10f1d3772fd)

###  Database :

![image](https://github.com/jayamoorthi/InventoryMicro/assets/41425769/9bb537f3-d727-49c2-8555-e666e3825109)

 

[github repo](https://github.com/jayamoorthi/InventoryMicro)

### Conclusion :
 This article could be very useful for beginner, to understand how to design and develop for Microservice architecture with practical implementation.