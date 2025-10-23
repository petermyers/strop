# Usage Examples

This document demonstrates how to use the multi-entry point system.

## Example 1: Import everything from main entry point

```typescript
import { createLibrary, Library, Config, capitalize, delay, formatDate } from 'strop'

// Use core functionality
const lib = createLibrary({
  name: 'my-app',
  version: '1.0.0',
  options: { debug: true }
})

console.log(lib.getName()) // 'my-app'
console.log(lib.getVersion()) // '1.0.0'

// Use utilities
const text = capitalize('hello world')
console.log(text) // 'Hello world'

await delay(1000)
console.log('1 second later...')
```

## Example 2: Import only core functionality (smaller bundle)

```typescript
import { createLibrary, type Config } from 'strop/core'

const lib = createLibrary({
  name: 'my-app',
  version: '1.0.0'
})

console.log(lib.getConfig())
// { name: 'my-app', version: '1.0.0' }
```

## Example 3: Import only utilities (smaller bundle)

```typescript
import { capitalize, delay, formatDate, isObject } from 'strop/utils'

// String utilities
console.log(capitalize('hello')) // 'Hello'

// Date utilities
console.log(formatDate(new Date())) // '2024-10-21T12:00:00.000Z'

// Type guards
console.log(isObject({})) // true
console.log(isObject([])) // false
console.log(isObject(null)) // false

// Async utilities
await delay(100)
console.log('Done!')
```

## Example 4: Tree-shaking demonstration

When you import from specific entry points, your bundler (webpack, vite, etc.) can eliminate unused code:

```typescript
// ❌ This imports ALL code from the library
import { capitalize } from 'strop'

// ✅ This only imports the utils module (smaller bundle)
import { capitalize } from 'strop/utils'
```

## Example 5: Type-only imports

```typescript
import type { Config, Library } from 'strop/core'

// Use types without importing runtime code
const config: Config = {
  name: 'my-app',
  version: '1.0.0'
}
```

## Bundle Size Comparison

Assuming each module is ~5KB:

- Importing from `strop`: ~15KB (all modules)
- Importing from `strop/core`: ~5KB (core only)
- Importing from `strop/utils`: ~5KB (utils only)
- Importing from both `/core` and `/utils`: ~10KB (specific modules only)

This is especially important for libraries that grow over time. Users can pick only what they need!
