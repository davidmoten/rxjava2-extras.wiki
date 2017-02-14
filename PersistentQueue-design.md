Similar to the operator `onBackpressureBufferToFile` want to provide an operator `persist` used like this:


```java
Flowable<T> flowable = ...;
DataSerializer<T> serializer = ...;
File directory = ...;
String prefix = ...;
long sinceTime = ...;

Flowable<T> persistedFlowable = flowable.compose(
  FlowableTransformers.persist(serializer, directory, prefix, sinceTime)
);
```

 
