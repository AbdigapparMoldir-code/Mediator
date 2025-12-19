```mermaid
classDiagram

%% =========================
%% Core pattern: Mediator
%% =========================
class MessageMediator {
  <<interface>>
  +register(module: Module)
  +send(message: Message)
}

class Module {
  <<interface>>
  +id() String
  +onMessage(message: Message)
  +send(message: Message)
}

class MessageBusMediator {
  -modules : Map~String, Module~
  -validator : MessageValidator
  -logger : InteractionLogger
  -notifier : AdminNotifier
  -dlq : DeadLetterStore
  -retryPolicy : RetryPolicy
  -rateLimit : RateLimitPolicy
  -circuitBreaker : CircuitBreakerPolicy
  +register(module: Module)
  +send(message: Message)
  -deliverWithRetry(receiver: Module, message: Message)
}

MessageMediator <|.. MessageBusMediator

class BaseModule {
  <<abstract>>
  -id : String
  #mediator : MessageMediator
  +id() String
  +send(message: Message)
}

Module <|.. BaseModule

class OrdersModule {
  +onMessage(message: Message)
}
class BillingModule {
  +onMessage(message: Message)
}
class ShippingModule {
  +onMessage(message: Message)
}

BaseModule <|-- OrdersModule
BaseModule <|-- BillingModule
BaseModule <|-- ShippingModule

BaseModule --> MessageMediator : uses
MessageBusMediator o-- "0..*" Module : registers

%% =========================
%% Message domain
%% =========================
class MessageType {
  <<enumeration>>
  ORDER_CREATED
  PAYMENT_REQUEST
  PAYMENT_CONFIRMED
  SHIP_REQUEST
  SHIP_CONFIRMED
}

class Message {
  -messageId : String
  -correlationId : String
  -type : MessageType
  -senderId : String
  -receiverId : String
  -payload : Map~String,Object~
  -createdAt : Instant
  +create(type: MessageType, senderId: String, receiverId: String, payload: Map~String,Object~, correlationId: String) Message
  +getMessageId() String
  +getCorrelationId() String
  +getType() MessageType
  +getSenderId() String
  +getReceiverId() String
  +getPayload() Map~String,Object~
  +getCreatedAt() Instant
}

Message --> MessageType

%% =========================
%% Validation
%% =========================
class ValidationNatije {
  -ok : boolean
  -error : String
  +ok() ValidationNatije
  +fail(error: String) ValidationNatije
  +isOk() boolean
  +getError() String
}

class MessageValidator {
  <<interface>>
  +validate(message: Message) ValidationNatije
}

class CompositeValidator {
  -validators : List~MessageValidator~
  +validate(message: Message) ValidationNatije
}

class StructureValidator {
  +validate(message: Message) ValidationNatije
}

class DataValidator {
  +validate(message: Message) ValidationNatije
}

MessageValidator <|.. CompositeValidator
MessageValidator <|.. StructureValidator
MessageValidator <|.. DataValidator

CompositeValidator o-- "1..*" MessageValidator : contains

MessageBusMediator --> MessageValidator : validates
MessageValidator --> ValidationNatije

%% =========================
%% Logging
%% =========================
class LogRecord {
  -time : Instant
  -messageId : String
  -correlationId : String
  -type : MessageType
  -sender : String
  -receiver : String
  -action : String
  -success : boolean
  -error : String
}

class InteractionLogger {
  <<interface>>
  +log(message: Message, action: String, success: boolean, error: String)
}

class InMemoryInteractionLogger {
  -records : List~LogRecord~
  +log(message: Message, action: String, success: boolean, error: String)
  +dump() List~LogRecord~
}

InteractionLogger <|.. InMemoryInteractionLogger
InMemoryInteractionLogger o-- "0..*" LogRecord

MessageBusMediator --> InteractionLogger : logs

%% =========================
%% Admin notify
%% =========================
class AdminNotifier {
  <<interface>>
  +notifyAdmins(subject: String, details: String)
}

class ConsoleAdminNotifier {
  +notifyAdmins(subject: String, details: String)
}

AdminNotifier <|.. ConsoleAdminNotifier
MessageBusMediator --> AdminNotifier : notifies

%% =========================
%% DLQ (Dead Letter Queue)
%% =========================
class DeadLetterRecord {
  -time : Instant
  -message : Message
  -reason : String
}

class DeadLetterStore {
  <<interface>>
  +put(message: Message, reason: String)
}

class InMemoryDeadLetterStore {
  -items : List~DeadLetterRecord~
  +put(message: Message, reason: String)
  +dump() List~DeadLetterRecord~
}

DeadLetterStore <|.. InMemoryDeadLetterStore
InMemoryDeadLetterStore o-- "0..*" DeadLetterRecord
DeadLetterRecord --> Message

MessageBusMediator --> DeadLetterStore : puts to DLQ

%% =========================
%% Policies
%% =========================
class RetryPolicy {
  -maxAttempts : int
  -baseDelayMs : long
  +getMaxAttempts() int
  +backoffSleep(attemptIndex: int)
}

class RateLimitPolicy {
  -maxPerWindow : int
  -windowMs : long
  -counters : Map~String,WindowCounter~
  +allow(senderId: String) boolean
}

class CircuitBreakerPolicy {
  -failThreshold : int
  -openMs : long
  -states : Map~String,CBState~
  +isOpen(receiverId: String) boolean
  +onSuccess(receiverId: String)
  +onFailure(receiverId: String)
}

MessageBusMediator --> RetryPolicy
MessageBusMediator --> RateLimitPolicy
MessageBusMediator --> CircuitBreakerPolicy
```
