Similar to the operator `onBackpressureBufferToFile` want to provide an operator `persist` used like this:

```java
Flowable<T> flowable = ...;
DataSerializer<T> serializer = ...;
File directory = ...;
String prefix = ...;
Callable<Long> sinceTime = ...;
long forceEvery  = 0; //use memory-mapping unforced

Flowable<T> persistedFlowable = flowable.compose(
  FlowableTransformers.persist(
    serializer,
    directory,
    prefix, 
    sinceTime, 
    forceEvery));
```

All emissions from `flowable` would be persisted to a file-based queue and on subscription all records that were persisted at timestamp after `sinceTime.call()` would be returned.

* The queue would survive application restarts/crashes reliably
* If `forceEvery == 1` then the queue would survive box crashes as well (but throughput would be much slower)

 
