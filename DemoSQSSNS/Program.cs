using Amazon;
using Amazon.Runtime;
using Amazon.SQS;
using Amazon.SQS.Model;
using Amazon.SimpleNotificationService;
using Amazon.SimpleNotificationService.Model;
using System.Text.Json;

// Alias para resolver ambigüedad entre SQS y SNS MessageAttributeValue
using SqsMessageAttributeValue = Amazon.SQS.Model.MessageAttributeValue;
using SnsMessageAttributeValue = Amazon.SimpleNotificationService.Model.MessageAttributeValue;

namespace AwsMessagingDemo
{
    class Program
    {
        // Configuración de LocalStack
        private const string LocalStackUrl = "http://localhost:4566";
        private const string Region = "us-east-1";

        // URLs de recursos
        private const string OrderQueueUrl = "http://localhost:4566/000000000000/order-processing-queue";
        private const string EmailQueueUrl = "http://localhost:4566/000000000000/email-notifications-queue";
        private const string OrderCreatedTopicArn = "arn:aws:sns:us-east-1:000000000000:OrderCreated";

        static async Task Main(string[] args)
        {
            Console.WriteLine("╔═══════════════════════════════════════════════════════════╗");
            Console.WriteLine("║   DEMO: Amazon SQS y SNS con LocalStack                  ║");
            Console.WriteLine("║   Curso Microservicios Nivel 2 - Semana 3               ║");
            Console.WriteLine("╚═══════════════════════════════════════════════════════════╝");
            Console.WriteLine();

            // Configurar clientes AWS para LocalStack
            var sqsClient = CreateSqsClient();
            var snsClient = CreateSnsClient();

            bool continuar = true;
            while (continuar)
            {
                Console.WriteLine();
                Console.WriteLine("═══════════════════════════════════════════════════════════");
                Console.WriteLine("Selecciona una opción:");
                Console.WriteLine("═══════════════════════════════════════════════════════════");
                Console.WriteLine("1. Enviar mensaje a cola SQS (directo)");
                Console.WriteLine("2. Recibir mensajes de cola SQS");
                Console.WriteLine("3. Publicar evento a SNS (fan-out a múltiples colas)");
                Console.WriteLine("4. Ver mensajes en cola de Email");
                Console.WriteLine("5. Demo completo: Crear orden y procesar");
                Console.WriteLine("6. Simular mensaje fallido (Dead Letter Queue)");
                Console.WriteLine("0. Salir");
                Console.WriteLine("═══════════════════════════════════════════════════════════");
                Console.Write("Opción: ");

                var opcion = Console.ReadLine();

                try
                {
                    switch (opcion)
                    {
                        case "1":
                            await EnviarMensajeDirectoSqs(sqsClient);
                            break;
                        case "2":
                            await RecibirMensajesSqs(sqsClient, OrderQueueUrl, "Pedidos");
                            break;
                        case "3":
                            await PublicarEventoSns(snsClient);
                            break;
                        case "4":
                            await RecibirMensajesSqs(sqsClient, EmailQueueUrl, "Email");
                            break;
                        case "5":
                            await DemoCompleto(sqsClient, snsClient);
                            break;
                        case "6":
                            await SimularMensajeFallido(sqsClient);
                            break;
                        case "0":
                            continuar = false;
                            Console.WriteLine("¡Hasta luego!");
                            break;
                        default:
                            Console.WriteLine("❌ Opción inválida");
                            break;
                    }
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"❌ Error: {ex.Message}");
                }
            }
        }

        #region Métodos de Configuración

        private static AmazonSQSClient CreateSqsClient()
        {
            var config = new AmazonSQSConfig
            {
                ServiceURL = LocalStackUrl,
                AuthenticationRegion = Region
            };

            var credentials = new BasicAWSCredentials("test", "test");
            return new AmazonSQSClient(credentials, config);
        }

        private static AmazonSimpleNotificationServiceClient CreateSnsClient()
        {
            var config = new Amazon.SimpleNotificationService.AmazonSimpleNotificationServiceConfig
            {
                ServiceURL = LocalStackUrl,
                AuthenticationRegion = Region
            };

            var credentials = new BasicAWSCredentials("test", "test");
            return new AmazonSimpleNotificationServiceClient(credentials, config);
        }

        #endregion

        #region Opción 1: Enviar mensaje directo a SQS

        private static async Task EnviarMensajeDirectoSqs(IAmazonSQS sqsClient)
        {
            Console.WriteLine();
            Console.WriteLine("─────────────────────────────────────────");
            Console.WriteLine("📤 ENVIAR MENSAJE DIRECTO A SQS");
            Console.WriteLine("─────────────────────────────────────────");

            var order = new
            {
                OrderId = Random.Shared.Next(1000, 9999),
                UserId = 2,
                TotalAmount = 299.99m,
                Items = new[]
                {
                    new { ProductId = 1, ProductName = "Laptop Dell XPS 15", Quantity = 1 }
                },
                Timestamp = DateTime.UtcNow
            };

            var messageBody = JsonSerializer.Serialize(order, new JsonSerializerOptions
            {
                WriteIndented = true
            });

            Console.WriteLine("Enviando pedido:");
            Console.WriteLine(messageBody);

            var request = new SendMessageRequest
            {
                QueueUrl = OrderQueueUrl,
                MessageBody = messageBody,
                MessageAttributes = new Dictionary<string, SqsMessageAttributeValue>
                {
                    { "OrderId", new SqsMessageAttributeValue
                        { DataType = "Number", StringValue = order.OrderId.ToString() }
                    },
                    { "Priority", new SqsMessageAttributeValue
                        { DataType = "String", StringValue = "Normal" }
                    }
                }
            };

            var response = await sqsClient.SendMessageAsync(request);

            Console.WriteLine($"✓ Mensaje enviado exitosamente");
            Console.WriteLine($"  MessageId: {response.MessageId}");
            Console.WriteLine($"  MD5: {response.MD5OfMessageBody}");
        }

        #endregion

        #region Opción 2: Recibir mensajes de SQS

        private static async Task RecibirMensajesSqs(IAmazonSQS sqsClient, string queueUrl, string queueName)
        {
            Console.WriteLine();
            Console.WriteLine("─────────────────────────────────────────");
            Console.WriteLine($"📥 RECIBIR MENSAJES DE COLA: {queueName}");
            Console.WriteLine("─────────────────────────────────────────");

            var request = new ReceiveMessageRequest
            {
                QueueUrl = queueUrl,
                MaxNumberOfMessages = 5,
                WaitTimeSeconds = 5,
                MessageAttributeNames = new List<string> { "All" },
                MessageSystemAttributeNames = new List<string> { "All" }
            };

            var response = await sqsClient.ReceiveMessageAsync(request);

            if (response.Messages.Count == 0)
            {
                Console.WriteLine("⚠️  No hay mensajes en la cola");
                return;
            }

            Console.WriteLine($"✓ Se recibieron {response.Messages.Count} mensaje(s):");
            Console.WriteLine();

            foreach (var message in response.Messages)
            {
                Console.WriteLine($"─── Mensaje ID: {message.MessageId} ───");
                Console.WriteLine($"Body: {message.Body}");

                if (message.MessageAttributes.Any())
                {
                    Console.WriteLine("Atributos:");
                    foreach (var attr in message.MessageAttributes)
                    {
                        Console.WriteLine($"  • {attr.Key}: {attr.Value.StringValue}");
                    }
                }

                Console.WriteLine("✓ Procesando mensaje...");
                await Task.Delay(500);

                await sqsClient.DeleteMessageAsync(new DeleteMessageRequest
                {
                    QueueUrl = queueUrl,
                    ReceiptHandle = message.ReceiptHandle
                });

                Console.WriteLine("✓ Mensaje eliminado de la cola");
                Console.WriteLine();
            }
        }

        #endregion

        #region Opción 3: Publicar evento a SNS

        private static async Task PublicarEventoSns(IAmazonSimpleNotificationService snsClient)
        {
            Console.WriteLine();
            Console.WriteLine("─────────────────────────────────────────");
            Console.WriteLine("📢 PUBLICAR EVENTO A SNS (FAN-OUT)");
            Console.WriteLine("─────────────────────────────────────────");

            var orderEvent = new
            {
                EventType = "OrderCreated",
                OrderId = Random.Shared.Next(1000, 9999),
                UserId = 2,
                TotalAmount = 599.98m,
                Items = new[]
                {
                    new { ProductId = 4, ProductName = "Monitor Samsung 27\" 4K", Quantity = 1 },
                    new { ProductId = 2, ProductName = "Mouse Logitech MX Master 3", Quantity = 1 }
                },
                Timestamp = DateTime.UtcNow
            };

            var messageBody = JsonSerializer.Serialize(orderEvent, new JsonSerializerOptions
            {
                WriteIndented = true
            });

            Console.WriteLine("Publicando evento:");
            Console.WriteLine(messageBody);

            var request = new PublishRequest
            {
                TopicArn = OrderCreatedTopicArn,
                Message = messageBody,
                Subject = "New Order Created",
                MessageAttributes = new Dictionary<string, SnsMessageAttributeValue>
                {
                    { "EventType", new SnsMessageAttributeValue
                        { DataType = "String", StringValue = "OrderCreated" }
                    },
                    { "OrderId", new SnsMessageAttributeValue
                        { DataType = "Number", StringValue = orderEvent.OrderId.ToString() }
                    }
                }
            };

            var response = await snsClient.PublishAsync(request);

            Console.WriteLine($"✓ Evento publicado exitosamente a SNS");
            Console.WriteLine($"  MessageId: {response.MessageId}");
            Console.WriteLine();
            Console.WriteLine("📬 El mensaje se envió automáticamente a:");
            Console.WriteLine("  • email-notifications-queue");
            Console.WriteLine("  • inventory-updates-queue");
            Console.WriteLine();
            Console.WriteLine("💡 Tip: Usa la opción 4 para ver los mensajes en la cola de Email");
        }

        #endregion

        #region Opción 5: Demo completo

        private static async Task DemoCompleto(IAmazonSQS sqsClient, IAmazonSimpleNotificationService snsClient)
        {
            Console.WriteLine();
            Console.WriteLine("╔═══════════════════════════════════════════════════════════╗");
            Console.WriteLine("║              DEMO COMPLETO: FLUJO DE PEDIDO               ║");
            Console.WriteLine("╚═══════════════════════════════════════════════════════════╝");
            Console.WriteLine();

            Console.WriteLine("📝 PASO 1: Crear nuevo pedido");
            Console.WriteLine("─────────────────────────────────────────");

            var order = new
            {
                OrderId = Random.Shared.Next(1000, 9999),
                UserId = 3,
                TotalAmount = 989.97m,
                Items = new[]
                {
                    new { ProductId = 4, ProductName = "Monitor Samsung 27\" 4K", Quantity = 1, Price = 449.99m },
                    new { ProductId = 3, ProductName = "Teclado Mecánico Corsair K95", Quantity = 1, Price = 189.99m },
                    new { ProductId = 7, ProductName = "Auriculares Sony WH-1000XM4", Quantity = 1, Price = 349.99m }
                },
                ShippingAddress = "Calle 5, Heredia, Costa Rica",
                Timestamp = DateTime.UtcNow
            };

            Console.WriteLine($"✓ Pedido #{order.OrderId} creado");
            Console.WriteLine($"  Usuario: {order.UserId}");
            Console.WriteLine($"  Total: ${order.TotalAmount}");
            Console.WriteLine($"  Items: {order.Items.Length}");
            await Task.Delay(1000);

            Console.WriteLine();
            Console.WriteLine("📢 PASO 2: Publicar evento OrderCreated a SNS");
            Console.WriteLine("─────────────────────────────────────────");

            var eventMessage = JsonSerializer.Serialize(new
            {
                EventType = "OrderCreated",
                order.OrderId,
                order.UserId,
                order.TotalAmount,
                order.Items,
                order.Timestamp
            });

            await snsClient.PublishAsync(new PublishRequest
            {
                TopicArn = OrderCreatedTopicArn,
                Message = eventMessage,
                Subject = $"Order #{order.OrderId} Created"
            });

            Console.WriteLine("✓ Evento publicado a SNS Topic: OrderCreated");
            Console.WriteLine("✓ Fan-out automático a colas suscritas:");
            Console.WriteLine("  → email-notifications-queue");
            Console.WriteLine("  → inventory-updates-queue");
            await Task.Delay(1500);

            Console.WriteLine();
            Console.WriteLine("📧 PASO 3: EmailService procesa notificación");
            Console.WriteLine("─────────────────────────────────────────");

            var emailResponse = await sqsClient.ReceiveMessageAsync(new ReceiveMessageRequest
            {
                QueueUrl = EmailQueueUrl,
                MaxNumberOfMessages = 1,
                WaitTimeSeconds = 2
            });

            if (emailResponse.Messages.Any())
            {
                Console.WriteLine("✓ Mensaje recibido de email-notifications-queue");
                Console.WriteLine("✓ Enviando email de confirmación al usuario...");
                await Task.Delay(1000);
                Console.WriteLine($"✓ Email enviado a usuario #{order.UserId}");

                await sqsClient.DeleteMessageAsync(new DeleteMessageRequest
                {
                    QueueUrl = EmailQueueUrl,
                    ReceiptHandle = emailResponse.Messages[0].ReceiptHandle
                });
            }

            Console.WriteLine();
            Console.WriteLine("📦 PASO 4: InventoryService actualiza stock");
            Console.WriteLine("─────────────────────────────────────────");
            Console.WriteLine("✓ Reservando productos del inventario...");

            foreach (var item in order.Items)
            {
                Console.WriteLine($"  • {item.ProductName} x{item.Quantity}");
                await Task.Delay(300);
            }

            Console.WriteLine("✓ Stock actualizado exitosamente");

            Console.WriteLine();
            Console.WriteLine("╔═══════════════════════════════════════════════════════════╗");
            Console.WriteLine("║                    ✓ DEMO COMPLETADO                      ║");
            Console.WriteLine("╚═══════════════════════════════════════════════════════════╝");
            Console.WriteLine();
            Console.WriteLine("Resumen del flujo:");
            Console.WriteLine($"  1. Pedido #{order.OrderId} creado en OrderService");
            Console.WriteLine("  2. Evento publicado a SNS Topic (OrderCreated)");
            Console.WriteLine("  3. SNS distribuyó automáticamente a 2 colas (fan-out)");
            Console.WriteLine("  4. EmailService envió notificación al usuario");
            Console.WriteLine("  5. InventoryService actualizó el stock");
            Console.WriteLine();
            Console.WriteLine("💡 Esto demuestra:");
            Console.WriteLine("   • Pub/Sub pattern con SNS");
            Console.WriteLine("   • Desacoplamiento de servicios");
            Console.WriteLine("   • Procesamiento asíncrono");
            Console.WriteLine("   • Fan-out confiable con SNS+SQS");
        }

        #endregion

        #region Opción 6: Simular mensaje fallido (DLQ)

        private static async Task SimularMensajeFallido(IAmazonSQS sqsClient)
        {
            Console.WriteLine();
            Console.WriteLine("─────────────────────────────────────────");
            Console.WriteLine("⚠️  SIMULAR MENSAJE FALLIDO (DLQ)");
            Console.WriteLine("─────────────────────────────────────────");

            var badOrder = new
            {
                OrderId = -1,
                UserId = 999,
                TotalAmount = -50m,
                InvalidData = true
            };

            var messageBody = JsonSerializer.Serialize(badOrder);

            await sqsClient.SendMessageAsync(new SendMessageRequest
            {
                QueueUrl = OrderQueueUrl,
                MessageBody = messageBody
            });

            Console.WriteLine("✓ Mensaje inválido enviado a la cola");
            Console.WriteLine();
            Console.WriteLine("Simulando 3 intentos de procesamiento fallidos...");

            for (int i = 1; i <= 3; i++)
            {
                await Task.Delay(1000);

                var response = await sqsClient.ReceiveMessageAsync(new ReceiveMessageRequest
                {
                    QueueUrl = OrderQueueUrl,
                    MaxNumberOfMessages = 1,
                    WaitTimeSeconds = 2
                });

                if (response.Messages.Any())
                {
                    var message = response.Messages[0];
                    Console.WriteLine($"❌ Intento {i}/3 - Procesamiento falló");
                    Console.WriteLine($"   Razón: Datos de pedido inválidos");
                }
            }

            Console.WriteLine();
            Console.WriteLine("⚠️  Después de 3 fallos, el mensaje se movió automáticamente a:");
            Console.WriteLine("   order-processing-dlq (Dead Letter Queue)");
            Console.WriteLine();
            Console.WriteLine("💡 En producción:");
            Console.WriteLine("   • Configurarías alarmas CloudWatch cuando DLQ > 0");
            Console.WriteLine("   • Un proceso revisaría la DLQ periódicamente");
            Console.WriteLine("   • Mensajes en DLQ se analizan manualmente o se reprocesa");
        }

        #endregion
    }
}