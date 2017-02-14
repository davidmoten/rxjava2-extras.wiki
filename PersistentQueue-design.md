Similar to the operator `onBackpressureBufferToFile` want to provide an operator `persist` used like this:

```java
Flowable<T> flowable = ...;
DataSerializer<T> serializer = ...;
File directory = ...;
String prefix = ...;
Callable<Long> sinceTime = ...;
long lifetimeMs = ...
long forceEvery  = 0; //use memory-mapping unforced

Flowable<T> persistedFlowable = flowable.compose(
  FlowableTransformers.persist(
    serializer,
    directory,
    prefix, 
    sinceTime, 
    forceEvery, 
    lifetimeMs));
```

All emissions from `flowable` would be persisted to a file-based queue and on subscription all records that were persisted at timestamp after `sinceTime.call()` would be returned.

* The queue would survive application restarts/crashes reliably (memory-mapped files are used which the OS guarantees will be persisted to disk even if the process is killed)
* The user configures the delivery likelihood by setting `forceEvery`
* Queues are accessed in the style of the Kafka log-appender (gimme what you've got since a specific time)

Design 
--------
Actions are:
* write to queue
* start read from `sinceTime`
* read next from queue
* recover space for reuse based on an `lifetimeMs`

## write

```
write zero length;
write content;
update metadata with next write position;
add position to index;
write length;
```

## read-since
```
get start number and last number from metadata;
find index number with latest start time less than or equal to `sinceTime` (use binary search);
if last time less in index less than `sinceTime` then use next index;
find first time in index greater than or equal to `sinceTime` using binary search;
```



 
