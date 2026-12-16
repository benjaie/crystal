# first

Yields the first entry in the array the given step yields.

The legacy second argument `false` accepts synchronous and async iterables.
This is deprecated and collects the entire list up front.

Usage:

```ts
const $firstItem = first($array);

const $firstItemFromIterable = first(iterable($iterable).items());
```
