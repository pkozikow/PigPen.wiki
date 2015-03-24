Start by requiring pigpen.core and pigpen.cascading:

``` clj
(require '[pigpen.core :as pig])
(require '[pigpen.cascading :as cs])
```

And create some mock data:

``` clj
(def foo (pig/return [{:a [1 2 3], :b 4, :c 5}]))
(def bar (pig/return [{:a [6 7 8], :b 9, :c 0}]))
```

### Function
Suppose you want to implement the following function:
``` clj
(fn [{:keys [a b c]}]
  {:a a
   :d (+ b c)})
```
In Cascading, you would create a class that implements Function:
``` java
class MyFunc extends BaseOperation implements Function {

  public MyFunc() {
    super(1, new Fields("output_field"));
  }

  @Override
  public void operate(FlowProcess flowProcess, FunctionCall functionCall) {
    Map<String, Integer> input = (Map) functionCall.getArguments().getObject(0);
    Map<String, Integer> result = new HashMap<String, Integer>();
    result.put("a", input.get("a"));
    result.put("d", input.get("b") + input.get("c"));
    functionCall.getOutputCollector().add(new Tuple(result));
  }
}
```
And then use it in your flow:
``` java
Pipe pipe = new Each(previous, new Fields("input_field"), new MyFunc(), new Fields("output_field"));
```
In PigPen, you use map:
``` clj
(pig/map (fn [{:keys [a b c]}]
           {:a a
            :d (+ b c)})
          previous)
```
### Flatten
Cascading doesn't have a flatten operation. Instead, it gives you the freedom to emit whatever you want from a function:
``` java
class MyFunc extends BaseOperation implements Function {

  public MyFunc() {
    super(1, new Fields("output_field"));
  }

  @Override
  public void operate(FlowProcess flowProcess, FunctionCall functionCall) {
    Map<String, List<Integer>> input = (Map) functionCall.getArguments().getObject(0);
    List<Integer> results = input.get("a");
    for (Integer result : results) {
      functionCall.getOutputCollector().add(new Tuple(result));
    }
  }
}

```
In PigPen, you would use mapcat to achieve the same:
``` clj
(pig/mapcat :a foo)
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