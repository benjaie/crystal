# last

Yields the last entry in the array yielded by the given step.

The legacy second argument `false` accepts synchronous and async iterables.
This is deprecated and collects the entire list up front.

Usage:

```ts
const $lastItem = last($array);

const $lastItemFromIterable = last(iterable($iterable).items());
```
