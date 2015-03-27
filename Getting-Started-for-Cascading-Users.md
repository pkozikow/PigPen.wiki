### Function
Suppose you want to implement the following function:
``` clj
(fn [x] (* x x))
```
In Cascading, you would create a class that implements Function:
``` java
public class Square extends BaseOperation implements Function {

  public Square() {
    super(1, new Fields("output_field"));
  }

  @Override
  public void operate(FlowProcess flowProcess, FunctionCall functionCall) {
    int x = functionCall.getArguments().getInteger(0);
    int result = x * x; 
    functionCall.getOutputCollector().add(new Tuple(result));
  }
}
```
And then use it in your flow:
``` java
Pipe pipe = new Each(previous, new Fields("input_field"), new Square(), new Fields("output_field"));
```
In PigPen, you use map:
``` clj
(pig/map (fn [x] (* x x))
         previous)
```
### Flatten
Cascading doesn't have a flatten operation. Instead, it gives you the freedom to emit whatever you want from a function:
``` java
class Flatten extends BaseOperation implements Function {

  public Flatten() {
    super(1, new Fields("output_field"));
  }

  @Override
  public void operate(FlowProcess flowProcess, FunctionCall functionCall) {
    List<Integer> input = (List<Integer>)functionCall.getArguments().getObject(0);
    for (Integer result : input) {
      functionCall.getOutputCollector().add(new Tuple(result));
    }
  }
}
```
In PigPen, you would use mapcat to achieve the same:
``` clj
(pig/mapcat identity previous)
```
### Filter
Just like with Function, Cascading requires you to write a custom class to implement a filter:
```java
class MyFilter extends BaseOperation implements Filter {

  @Override
  public boolean isRemove(FlowProcess flowProcess, FilterCall filterCall) {
    Map<String, Integer> input = (Map) filterCall.getArguments().getObject(0);
    Integer val = input.get("a");
    return !(val != null && val == 1);
  }
}
```
In PigPen, you use filter and a function that returns true for all values you want to keep.
``` clj
(pig/filter (fn [{:keys [a]}] (= a 1)) foo)
```
Notice that the logic is the opposite of what goes into isRemove in the cascading version, which returns true for values you want to discard.