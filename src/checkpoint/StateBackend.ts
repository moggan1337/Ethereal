/**
 * Ethereal - Distributed Stream Processing with Exactly-Once Semantics
 * State Backend and Keyed State Management
 */

import {
  StateBackend,
  ValueState,
  ListState,
  MapState,
  AggregatingState,
  StateDescriptor,
  StreamRecord,
  Watermark,
  Aggregator,
  OperatorSnapshot,
} from '../types';

/**
 * In-memory state backend for development and testing
 */
export class MemoryStateBackend implements StateBackend {
  private namespaces: Map<string, Map<string, Uint8Array>> = new Map();
  private checkpointData: Map<string, Uint8Array> = new Map();

  /**
   * Get a value from state
   */
  async get<K, V>(namespace: string, key: K): Promise<V | undefined> {
    const ns = this.namespaces.get(namespace);
    if (!ns) return undefined;
    
    const value = ns.get(String(key));
    if (!value) return undefined;
    
    return this.deserialize<V>(value);
  }

  /**
   * Put a value into state
   */
  async put<K, V>(namespace: string, key: K, value: V): Promise<void> {
    if (!this.namespaces.has(namespace)) {
      this.namespaces.set(namespace, new Map());
    }
    
    const serialized = this.serialize(value);
    this.namespaces.get(namespace)!.set(String(key), serialized);
  }

  /**
   * Remove a value from state
   */
  async remove<K>(namespace: string, key: K): Promise<void> {
    this.namespaces.get(namespace)?.delete(String(key));
  }

  /**
   * Iterate over all keys in a namespace
   */
  async *iterate(namespace: string): AsyncIterable<[string, unknown]> {
    const ns = this.namespaces.get(namespace);
    if (!ns) return;

    for (const [key, value] of ns.entries()) {
      yield [key, this.deserialize(value)];
    }
  }

  /**
   * Create a checkpoint of all state
   */
  async checkpoint(checkpointId: string): Promise<Uint8Array> {
    const data: SerializedNamespace[] = [];
    
    for (const [namespace, entries] of this.namespaces.entries()) {
      const serializedEntries: [string, string][] = [];
      for (const [key, value] of entries.entries()) {
        serializedEntries.push([key, this.uint8ArrayToBase64(value)]);
      }
      data.push({ namespace, entries: serializedEntries });
    }

    const jsonData = JSON.stringify(data);
    const bytes = new TextEncoder().encode(jsonData);
    this.checkpointData.set(checkpointId, bytes);
    
    return bytes;
  }

  /**
   * Restore state from a checkpoint
   */
  async restore(checkpointId: string, data: Uint8Array): Promise<void> {
    this.namespaces.clear();
    
    const decoder = new TextDecoder();
    const jsonData = decoder.decode(data);
    const serialized: SerializedNamespace[] = JSON.parse(jsonData);

    for (const ns of serialized) {
      const entries = new Map<string, Uint8Array>();
      for (const [key, value] of ns.entries) {
        entries.set(key, this.base64ToUint8Array(value));
      }
      this.namespaces.set(ns.namespace, entries);
    }
  }

  /**
   * Clear all state in a namespace
   */
  async clear(namespace: string): Promise<void> {
    this.namespaces.delete(namespace);
  }

  /**
   * Get checkpoint data
   */
  getCheckpointData(checkpointId: string): Uint8Array | undefined {
    return this.checkpointData.get(checkpointId);
  }

  /**
   * Serialize a value
   */
  private serialize<T>(value: T): Uint8Array {
    const json = JSON.stringify(value);
    return new TextEncoder().encode(json);
  }

  /**
   * Deserialize a value
   */
  private deserialize<T>(bytes: Uint8Array): T {
    const json = new TextDecoder().decode(bytes);
    return JSON.parse(json);
  }

  /**
   * Convert Uint8Array to base64
   */
  private uint8ArrayToBase64(bytes: Uint8Array): string {
    let binary = '';
    for (let i = 0; i < bytes.length; i++) {
      binary += String.fromCharCode(bytes[i]);
    }
    return btoa(binary);
  }

  /**
   * Convert base64 to Uint8Array
   */
  private base64ToUint8Array(base64: string): Uint8Array {
    const binary = atob(base64);
    const bytes = new Uint8Array(binary.length);
    for (let i = 0; i < binary.length; i++) {
      bytes[i] = binary.charCodeAt(i);
    }
    return bytes;
  }
}

/**
 * RocksDB state backend for production use
 * Note: This is a simplified implementation - actual RocksDB requires native bindings
 */
export class RocksDBStateBackend implements StateBackend {
  private dbPath: string;
  private cache: MemoryStateBackend;
  private writeBufferSize: number;
  private maxBackgroundJobs: number;

  constructor(
    dbPath: string,
    writeBufferSizeMb: number = 64,
    maxBackgroundJobs: number = 4
  ) {
    this.dbPath = dbPath;
    this.cache = new MemoryStateBackend();
    this.writeBufferSize = writeBufferSizeMb * 1024 * 1024;
    this.maxBackgroundJobs = maxBackgroundJobs;
  }

  async get<K, V>(namespace: string, key: K): Promise<V | undefined> {
    // Try cache first
    const cached = await this.cache.get(namespace, key);
    if (cached !== undefined) {
      return cached;
    }

    // Would read from RocksDB here
    // For now, return undefined
    return undefined;
  }

  async put<K, V>(namespace: string, key: K, value: V): Promise<void> {
    // Write to cache
    await this.cache.put(namespace, key, value);
    
    // Write to RocksDB (async, batched)
    // In production, this would batch writes for efficiency
  }

  async remove<K>(namespace: string, key: K): Promise<void> {
    await this.cache.remove(namespace, key);
  }

  async *iterate(namespace: string): AsyncIterable<[string, unknown]> {
    yield* this.cache.iterate(namespace);
  }

  async checkpoint(checkpointId: string): Promise<Uint8Array> {
    return this.cache.checkpoint(checkpointId);
  }

  async restore(checkpointId: string, data: Uint8Array): Promise<void> {
    await this.cache.restore(checkpointId, data);
  }

  async clear(namespace: string): Promise<void> {
    await this.cache.clear(namespace);
  }

  /**
   * Compact the RocksDB database
   */
  async compact(): Promise<void> {
    // Would trigger RocksDB compaction
  }

  /**
   * Get database statistics
   */
  async getStats(): Promise<RocksDBStats> {
    return {
      approximateSize: 0,
      numberOfKeys: 0,
      cacheHitRate: 1.0,
    };
  }
}

interface SerializedNamespace {
  namespace: string;
  entries: [string, string][];
}

interface RocksDBStats {
  approximateSize: number;
  numberOfKeys: number;
  cacheHitRate: number;
}

/**
 * Value state interface for keyed state
 */
export class ValueStateImpl<T> implements ValueState<T> {
  private backend: StateBackend;
  private namespace: string;
  private name: string;
  private defaultValue: T | undefined;

  constructor(
    backend: StateBackend,
    namespace: string,
    name: string,
    defaultValue?: T
  ) {
    this.backend = backend;
    this.namespace = namespace;
    this.name = name;
    this.defaultValue = defaultValue;
  }

  async get(): Promise<T | undefined> {
    const value = await this.backend.get<string, T>(this.namespace, this.name);
    return value ?? this.defaultValue;
  }

  async update(value: T): Promise<void> {
    await this.backend.put(this.namespace, this.name, value);
  }

  async clear(): Promise<void> {
    await this.backend.remove(this.namespace, this.name);
  }

  async exists(): Promise<boolean> {
    const value = await this.backend.get<string, T>(this.namespace, this.name);
    return value !== undefined;
  }
}

/**
 * List state interface for keyed state
 */
export class ListStateImpl<T> implements ListState<T> {
  private backend: StateBackend;
  private namespace: string;
  private name: string;

  constructor(backend: StateBackend, namespace: string, name: string) {
    this.backend = backend;
    this.namespace = namespace;
    this.name = name;
  }

  async get(): Promise<T[] | undefined> {
    return this.backend.get<string, T[]>(this.namespace, this.name);
  }

  async add(value: T): Promise<void> {
    const list = (await this.get()) || [];
    list.push(value);
    await this.backend.put(this.namespace, this.name, list);
  }

  async addAll(values: T[]): Promise<void> {
    const list = (await this.get()) || [];
    list.push(...values);
    await this.backend.put(this.namespace, this.name, list);
  }

  async update(values: T[]): Promise<void> {
    await this.backend.put(this.namespace, this.name, values);
  }

  async clear(): Promise<void> {
    await this.backend.remove(this.namespace, this.name);
  }

  async size(): Promise<number> {
    const list = await this.get();
    return list?.length || 0;
  }

  async getIterator(): Promise<AsyncIterableIterator<T>> {
    const list = (await this.get()) || [];
    return (async function* () {
      for (const item of list) {
        yield item;
      }
    })();
  }
}

/**
 * Map state interface for keyed state
 */
export class MapStateImpl<K, V> implements MapState<K, V> {
  private backend: StateBackend;
  private namespace: string;
  private name: string;

  constructor(backend: StateBackend, namespace: string, name: string) {
    this.backend = backend;
    this.namespace = namespace;
    this.name = name;
  }

  async get(key: K): Promise<V | undefined> {
    const map = await this.getMap();
    return map.get(String(key));
  }

  async put(key: K, value: V): Promise<void> {
    const map = await this.getMap();
    map.set(String(key), value);
    await this.saveMap(map);
  }

  async putAll(entries: Map<K, V>): Promise<void> {
    const map = await this.getMap();
    for (const [key, value] of entries) {
      map.set(String(key), value);
    }
    await this.saveMap(map);
  }

  async remove(key: K): Promise<void> {
    const map = await this.getMap();
    map.delete(String(key));
    await this.saveMap(map);
  }

  async contains(key: K): Promise<boolean> {
    const map = await this.getMap();
    return map.has(String(key));
  }

  async entries(): Promise<[K, V][]> {
    const map = await this.getMap();
    const result: [K, V][] = [];
    for (const [key, value] of map) {
      result.push([key as unknown as K, value as V]);
    }
    return result;
  }

  async keys(): Promise<K[]> {
    const map = await this.getMap();
    return Array.from(map.keys()) as K[];
  }

  async values(): Promise<V[]> {
    const map = await this.getMap();
    return Array.from(map.values()) as V[];
  }

  async size(): Promise<number> {
    const map = await this.getMap();
    return map.size;
  }

  async clear(): Promise<void> {
    await this.backend.remove(this.namespace, this.name);
  }

  private async getMap(): Promise<Map<string, V>> {
    const map = await this.backend.get<string, Map<string, V>>(this.namespace, this.name);
    return map || new Map();
  }

  private async saveMap(map: Map<string, V>): Promise<void> {
    await this.backend.put(this.namespace, this.name, map);
  }
}

/**
 * Aggregating state interface for keyed state
 */
export class AggregatingStateImpl<S, T, R> implements AggregatingState<S, T, R> {
  private backend: StateBackend;
  private namespace: string;
  private name: string;
  private aggregator: Aggregator<S, T, R>;
  private initialValue: S;

  constructor(
    backend: StateBackend,
    namespace: string,
    name: string,
    aggregator: Aggregator<S, T, R>,
    initialValue: S
  ) {
    this.backend = backend;
    this.namespace = namespace;
    this.name = name;
    this.aggregator = aggregator;
    this.initialValue = initialValue;
  }

  async get(): Promise<R | undefined> {
    const accumulator = await this.getAccumulator();
    return this.aggregator.getResult(accumulator);
  }

  async getAccumulator(): Promise<S> {
    const accumulator = await this.backend.get<string, S>(this.namespace, this.name);
    return accumulator ?? this.aggregator.createAccumulator();
  }

  async add(value: T): Promise<void> {
    const accumulator = await this.getAccumulator();
    const newAccumulator = this.aggregator.add(value, accumulator);
    await this.backend.put(this.namespace, this.name, newAccumulator);
  }

  async merge(accumulator: S): Promise<void> {
    const currentAccumulator = await this.getAccumulator();
    const mergedAccumulator = this.aggregator.merge(currentAccumulator, accumulator);
    await this.backend.put(this.namespace, this.name, mergedAccumulator);
  }

  async clear(): Promise<void> {
    await this.backend.remove(this.namespace, this.name);
  }
}

/**
 * State store factory for creating state instances
 */
export class StateStoreFactory {
  private backend: StateBackend;

  constructor(backend: StateBackend) {
    this.backend = backend;
  }

  /**
   * Create a value state
   */
  createValueState<T>(
    namespace: string,
    name: string,
    defaultValue?: T
  ): ValueState<T> {
    return new ValueStateImpl(this.backend, namespace, name, defaultValue);
  }

  /**
   * Create a list state
   */
  createListState<T>(namespace: string, name: string): ListState<T> {
    return new ListStateImpl(this.backend, namespace, name);
  }

  /**
   * Create a map state
   */
  createMapState<K, V>(namespace: string, name: string): MapState<K, V> {
    return new MapStateImpl(this.backend, namespace, name);
  }

  /**
   * Create an aggregating state
   */
  createAggregatingState<S, T, R>(
    namespace: string,
    name: string,
    aggregator: Aggregator<S, T, R>,
    initialValue: S
  ): AggregatingState<S, T, R> {
    return new AggregatingStateImpl(
      this.backend,
      namespace,
      name,
      aggregator,
      initialValue
    );
  }
}

// Re-export state interfaces
export interface ValueState<T> {
  get(): Promise<T | undefined>;
  update(value: T): Promise<void>;
  clear(): Promise<void>;
  exists(): Promise<boolean>;
}

export interface ListState<T> {
  get(): Promise<T[] | undefined>;
  add(value: T): Promise<void>;
  addAll(values: T[]): Promise<void>;
  update(values: T[]): Promise<void>;
  clear(): Promise<void>;
  size(): Promise<number>;
  getIterator(): Promise<AsyncIterableIterator<T>>;
}

export interface MapState<K, V> {
  get(key: K): Promise<V | undefined>;
  put(key: K, value: V): Promise<void>;
  putAll(entries: Map<K, V>): Promise<void>;
  remove(key: K): Promise<void>;
  contains(key: K): Promise<boolean>;
  entries(): Promise<[K, V][]>;
  keys(): Promise<K[]>;
  values(): Promise<V[]>;
  size(): Promise<number>;
  clear(): Promise<void>;
}

export interface AggregatingState<S, T, R> {
  get(): Promise<R | undefined>;
  getAccumulator(): Promise<S>;
  add(value: T): Promise<void>;
  merge(accumulator: S): Promise<void>;
  clear(): Promise<void>;
}

/**
 * Window state manager for windowed operations
 */
export class WindowStateManager<T> {
  private backend: StateBackend;
  private namespace: string;
  private allowedLateness: number;

  constructor(backend: StateBackend, namespace: string, allowedLatenessMs: number = 0) {
    this.backend = backend;
    this.namespace = namespace;
    this.allowedLateness = allowedLatenessMs;
  }

  /**
   * Add a record to a window
   */
  async addToWindow(windowId: string, record: StreamRecord<T>): Promise<void> {
    const windowRecords = await this.getWindowRecords(windowId);
    windowRecords.push(record);
    await this.backend.put(this.namespace, `window:${windowId}`, windowRecords);
  }

  /**
   * Get all records in a window
   */
  async getWindowRecords(windowId: string): Promise<StreamRecord<T>[]> {
    const records = await this.backend.get<string, StreamRecord<T>[]>(
      this.namespace,
      `window:${windowId}`
    );
    return records || [];
  }

  /**
   * Clear a window
   */
  async clearWindow(windowId: string): Promise<void> {
    await this.backend.remove(this.namespace, `window:${windowId}`);
  }

  /**
   * Get all window IDs
   */
  async getWindowIds(): Promise<string[]> {
    const ids: string[] = [];
    for await (const [key] of this.backend.iterate(this.namespace)) {
      if (key.startsWith('window:')) {
        ids.push(key.substring(7));
      }
    }
    return ids;
  }

  /**
   * Prune windows that are past allowed lateness
   */
  async pruneOldWindows(currentWatermark: Watermark): Promise<string[]> {
    const windowIds = await this.getWindowIds();
    const pruned: string[] = [];
    const cutoffTime = currentWatermark.timestamp - this.allowedLateness;

    for (const windowId of windowIds) {
      // Parse window end time from windowId
      const endTime = this.parseWindowEndTime(windowId);
      if (endTime < cutoffTime) {
        await this.clearWindow(windowId);
        pruned.push(windowId);
      }
    }

    return pruned;
  }

  /**
   * Parse window end time from window ID
   */
  private parseWindowEndTime(windowId: string): number {
    // Format: "window-start-end" or similar
    const parts = windowId.split('-');
    if (parts.length >= 2) {
      return parseInt(parts[parts.length - 1], 10);
    }
    return 0;
  }

  /**
   * Merge two windows
   */
  async mergeWindows(sourceWindowId: string, targetWindowId: string): Promise<void> {
    const sourceRecords = await this.getWindowRecords(sourceWindowId);
    const targetRecords = await this.getWindowRecords(targetWindowId);
    
    targetRecords.push(...sourceRecords);
    await this.backend.put(this.namespace, `window:${targetWindowId}`, targetRecords);
    await this.clearWindow(sourceWindowId);
  }
}
