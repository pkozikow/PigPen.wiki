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
      functionCall.getOutputCollector().add(new Tuple());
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
