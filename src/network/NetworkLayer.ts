/**
 * Ethereal - Distributed Stream Processing with Exactly-Once Semantics
 * Network Layer - Distributed Communication and Data Transfer
 */

import { StreamRecord, Watermark, RecordId, ChannelMetrics, FlowControlSignal, FlowControlType } from '../types';

/**
 * Network client for communication between operators
 */
export class NetworkClient {
  private connections: Map<string, NetworkConnection> = new Map();
  private serializer: RecordSerializer;
  private compression: Compression;
  private encryption: Encryption | null = null;

  constructor() {
    this.serializer = new JSONRecordSerializer();
    this.compression = new ZlibCompression();
  }

  /**
   * Connect to a remote operator
   */
  async connect(operatorId: string, address: string, port: number): Promise<NetworkConnection> {
    const connectionId = `${operatorId}-${address}:${port}`;
    
    if (this.connections.has(connectionId)) {
      return this.connections.get(connectionId)!;
    }

    const connection = new NetworkConnection(connectionId, address, port, this);
    this.connections.set(connectionId, connection);
    
    await connection.connect();
    return connection;
  }

  /**
   * Disconnect from a remote operator
   */
  async disconnect(connectionId: string): Promise<void> {
    const connection = this.connections.get(connectionId);
    if (connection) {
      await connection.close();
      this.connections.delete(connectionId);
    }
  }

  /**
   * Send data to a connection
   */
  async send(connectionId: string, data: NetworkMessage): Promise<void> {
    const connection = this.connections.get(connectionId);
    if (!connection) {
      throw new Error(`Connection ${connectionId} not found`);
    }
    await connection.send(data);
  }

  /**
   * Serialize a record
   */
  serialize(record: StreamRecord): Uint8Array {
    return this.serializer.serialize(record);
  }

  /**
   * Deserialize a record
   */
  deserialize(data: Uint8Array): StreamRecord {
    return this.serializer.deserialize(data);
  }

  /**
   * Set encryption
   */
  setEncryption(key: Buffer): void {
    this.encryption = new AESEncryption(key);
  }

  /**
   * Compress data
   */
  compress(data: Uint8Array): Uint8Array {
    return this.compression.compress(data);
  }

  /**
   * Decompress data
   */
  decompress(data: Uint8Array): Uint8Array {
    return this.compression.decompress(data);
  }
}

/**
 * Network connection to a remote operator
 */
export class NetworkConnection {
  private connectionId: string;
  private address: string;
  private port: number;
  private client: NetworkClient;
  private socket: MockSocket;
  private isConnected: boolean = false;
  private pendingMessages: NetworkMessage[] = [];
  private listeners: ConnectionListener[] = [];
  private metrics: ConnectionMetrics;

  constructor(
    connectionId: string,
    address: string,
    port: number,
    client: NetworkClient
  ) {
    this.connectionId = connectionId;
    this.address = address;
    this.port = port;
    this.client = client;
    this.socket = new MockSocket(address, port);
    this.metrics = {
      messagesSent: 0,
      messagesReceived: 0,
      bytesSent: 0,
      bytesReceived: 0,
      latencyMs: 0,
      lastActivity: Date.now(),
    };
  }

  /**
   * Connect to the remote endpoint
   */
  async connect(): Promise<void> {
    await this.socket.connect();
    this.isConnected = true;
    
    // Send any pending messages
    for (const message of this.pendingMessages) {
      await this.send(message);
    }
    this.pendingMessages = [];

    this.notifyListeners({ type: 'connected' });
  }

  /**
   * Send a message
   */
  async send(message: NetworkMessage): Promise<void> {
    if (!this.isConnected) {
      this.pendingMessages.push(message);
      return;
    }

    const startTime = Date.now();
    const serialized = this.serializeMessage(message);
    
    await this.socket.write(serialized);
    
    this.metrics.messagesSent++;
    this.metrics.bytesSent += serialized.length;
    this.metrics.latencyMs = Date.now() - startTime;
    this.metrics.lastActivity = Date.now();
  }

  /**
   * Receive messages
   */
  async receive(): Promise<NetworkMessage | null> {
    if (!this.isConnected) return null;

    const data = await this.socket.read();
    if (!data) return null;

    this.metrics.messagesReceived++;
    this.metrics.bytesReceived += data.length;
    this.metrics.lastActivity = Date.now();

    return this.deserializeMessage(data);
  }

  /**
   * Close the connection
   */
  async close(): Promise<void> {
    await this.socket.close();
    this.isConnected = false;
    this.notifyListeners({ type: 'disconnected' });
  }

  /**
   * Get connection metrics
   */
  getMetrics(): ConnectionMetrics {
    return { ...this.metrics };
  }

  /**
   * Check if connected
   */
  isOpen(): boolean {
    return this.isConnected;
  }

  private serializeMessage(message: NetworkMessage): Uint8Array {
    const json = JSON.stringify(message);
    return new TextEncoder().encode(json);
  }

  private deserializeMessage(data: Uint8Array): NetworkMessage {
    const json = new TextDecoder().decode(data);
    return JSON.parse(json);
  }

  private notifyListeners(event: ConnectionEvent): void {
    for (const listener of this.listeners) {
      listener.onConnectionEvent(this.connectionId, event);
    }
  }

  addListener(listener: ConnectionListener): void {
    this.listeners.push(listener);
  }

  removeListener(listener: ConnectionListener): void {
    const idx = this.listeners.indexOf(listener);
    if (idx >= 0) this.listeners.splice(idx, 1);
  }
}

export interface ConnectionMetrics {
  messagesSent: number;
  messagesReceived: number;
  bytesSent: number;
  bytesReceived: number;
  latencyMs: number;
  lastActivity: number;
}

export interface NetworkMessage {
  type: MessageType;
  sourceId: string;
  targetId: string;
  payload: unknown;
  correlationId: string;
  timestamp: number;
  headers: Record<string, string>;
}

export enum MessageType {
  DATA = 'DATA',
  WATERMARK = 'WATERMARK',
  CHECKPOINT = 'CHECKPOINT',
  CHECKPOINT_ACK = 'CHECKPOINT_ACK',
  BACKPRESSURE = 'BACKPRESSURE',
  CONTROL = 'CONTROL',
  HEARTBEAT = 'HEARTBEAT',
}

export interface ConnectionListener {
  onConnectionEvent(connectionId: string, event: ConnectionEvent): void;
}

export type ConnectionEvent =
  | { type: 'connected' }
  | { type: 'disconnected' }
  | { type: 'error'; error: Error };

/**
 * Mock socket for development/testing
 */
class MockSocket {
  private address: string;
  private port: number;
  private buffer: Uint8Array[] = [];
  private connected: boolean = false;

  constructor(address: string, port: number) {
    this.address = address;
    this.port = port;
  }

  async connect(): Promise<void> {
    // Simulate connection
    this.connected = true;
  }

  async write(data: Uint8Array): Promise<void> {
    // Simulate write with latency
    await new Promise(resolve => setTimeout(resolve, 1));
    this.buffer.push(data);
  }

  async read(): Promise<Uint8Array | null> {
    // Simulate read
    await new Promise(resolve => setTimeout(resolve, 1));
    return this.buffer.shift() || null;
  }

  async close(): Promise<void> {
    this.connected = false;
    this.buffer = [];
  }
}

/**
 * Record serializer
 */
export interface RecordSerializer {
  serialize(record: StreamRecord): Uint8Array;
  deserialize(data: Uint8Array): StreamRecord;
}

export class JSONRecordSerializer implements RecordSerializer {
  serialize(record: StreamRecord): Uint8Array {
    const json = JSON.stringify(record);
    return new TextEncoder().encode(json);
  }

  deserialize(data: Uint8Array): StreamRecord {
    const json = new TextDecoder().decode(data);
    return JSON.parse(json);
  }
}

/**
 * Avro serializer for schema evolution
 */
export class AvroRecordSerializer implements RecordSerializer {
  private schema: any;

  constructor(schema: any) {
    this.schema = schema;
  }

  serialize(record: StreamRecord): Uint8Array {
    // Simplified Avro serialization
    const json = JSON.stringify(record);
    return new TextEncoder().encode(json);
  }

  deserialize(data: Uint8Array): StreamRecord {
    const json = new TextDecoder().decode(data);
    return JSON.parse(json);
  }
}

/**
 * Protocol buffers serializer
 */
export class ProtobufRecordSerializer implements RecordSerializer {
  private schema: any;

  constructor(schema: any) {
    this.schema = schema;
  }

  serialize(record: StreamRecord): Uint8Array {
    // Simplified Protobuf serialization
    const json = JSON.stringify(record);
    return new TextEncoder().encode(json);
  }

  deserialize(data: Uint8Array): StreamRecord {
    const json = new TextDecoder().decode(data);
    return JSON.parse(json);
  }
}

/**
 * Compression algorithms
 */
export interface Compression {
  compress(data: Uint8Array): Uint8Array;
  decompress(data: Uint8Array): Uint8Array;
}

export class ZlibCompression implements Compression {
  compress(data: Uint8Array): Uint8Array {
    // Simplified compression - in real implementation use zlib
    return data;
  }

  decompress(data: Uint8Array): Uint8Array {
    return data;
  }
}

export class SnappyCompression implements Compression {
  compress(data: Uint8Array): Uint8Array {
    // Simplified Snappy compression
    return data;
  }

  decompress(data: Uint8Array): Uint8Array {
    return data;
  }
}

export class LZ4Compression implements Compression {
  compress(data: Uint8Array): Uint8Array {
    // Simplified LZ4 compression
    return data;
  }

  decompress(data: Uint8Array): Uint8Array {
    return data;
  }
}

/**
 * Encryption
 */
export interface Encryption {
  encrypt(data: Uint8Array): Uint8Array;
  decrypt(data: Uint8Array): Uint8Array;
}

export class AESEncryption implements Encryption {
  private key: Buffer;

  constructor(key: Buffer) {
    this.key = key;
  }

  encrypt(data: Uint8Array): Uint8Array {
    // Simplified AES encryption
    return data;
  }

  decrypt(data: Uint8Array): Uint8Array {
    return data;
  }
}

/**
 * Network metrics collector
 */
export class NetworkMetricsCollector {
  private connectionMetrics: Map<string, ConnectionMetrics> = new Map();
  private aggregationInterval: number = 60000;
  private history: NetworkMetricsSnapshot[] = [];
  private maxHistory: number = 60;

  /**
   * Record metrics for a connection
   */
  recordMetrics(connectionId: string, metrics: ConnectionMetrics): void {
    this.connectionMetrics.set(connectionId, metrics);
  }

  /**
   * Get aggregated network metrics
   */
  getAggregatedMetrics(): AggregatedNetworkMetrics {
    let totalMessagesSent = 0;
    let totalMessagesReceived = 0;
    let totalBytesSent = 0;
    let totalBytesReceived = 0;
    let avgLatency = 0;
    let activeConnections = 0;

    for (const metrics of this.connectionMetrics.values()) {
      totalMessagesSent += metrics.messagesSent;
      totalMessagesReceived += metrics.messagesReceived;
      totalBytesSent += metrics.bytesSent;
      totalBytesReceived += metrics.bytesReceived;
      avgLatency += metrics.latencyMs;
      if (metrics.lastActivity > Date.now() - 30000) {
        activeConnections++;
      }
    }

    const count = this.connectionMetrics.size;
    avgLatency = count > 0 ? avgLatency / count : 0;

    return {
      totalMessagesSent,
      totalMessagesReceived,
      totalBytesSent,
      totalBytesReceived,
      averageLatencyMs: avgLatency,
      activeConnections,
      totalConnections: count,
      throughputMbps: this.calculateThroughput(),
    };
  }

  /**
   * Take a snapshot
   */
  takeSnapshot(): NetworkMetricsSnapshot {
    const metrics = this.getAggregatedMetrics();
    const snapshot: NetworkMetricsSnapshot = {
      timestamp: Date.now(),
      ...metrics,
    };

    this.history.push(snapshot);
    if (this.history.length > this.maxHistory) {
      this.history.shift();
    }

    return snapshot;
  }

  /**
   * Get history
   */
  getHistory(): NetworkMetricsSnapshot[] {
    return [...this.history];
  }

  private calculateThroughput(): number {
    if (this.history.length < 2) return 0;

    const recent = this.history[this.history.length - 1];
    const older = this.history[this.history.length - 2];
    const timeDiff = (recent.timestamp - older.timestamp) / 1000;

    if (timeDiff === 0) return 0;

    const bytesDiff = recent.totalBytesReceived - older.totalBytesReceived;
    return (bytesDiff * 8) / (timeDiff * 1000000); // Mbps
  }
}

export interface AggregatedNetworkMetrics {
  totalMessagesSent: number;
  totalMessagesReceived: number;
  totalBytesSent: number;
  totalBytesReceived: number;
  averageLatencyMs: number;
  activeConnections: number;
  totalConnections: number;
  throughputMbps: number;
}

export interface NetworkMetricsSnapshot extends AggregatedNetworkMetrics {
  timestamp: number;
}

/**
 * Message router for directing messages to correct partitions
 */
export class MessageRouter {
  private partitions: Map<number, PartitionInfo> = new Map();
  private routingStrategy: RoutingStrategy;

  constructor(routingStrategy: RoutingStrategy = RoutingStrategy.HASH) {
    this.routingStrategy = routingStrategy;
  }

  /**
   * Register a partition
   */
  registerPartition(partitionId: number, operatorId: string, address: string): void {
    this.partitions.set(partitionId, {
      partitionId,
      operatorId,
      address,
      status: 'ACTIVE',
    });
  }

  /**
   * Unregister a partition
   */
  unregisterPartition(partitionId: number): void {
    this.partitions.delete(partitionId);
  }

  /**
   * Route a message to the correct partition
   */
  route(message: NetworkMessage): number {
    switch (this.routingStrategy) {
      case RoutingStrategy.HASH:
        return this.hashRoute(message);
      case RoutingStrategy.ROUND_ROBIN:
        return this.roundRobinRoute();
      case RoutingStrategy.BROADCAST:
        return -1; // Special marker for broadcast
      default:
        return 0;
    }
  }

  /**
   * Get all partitions for broadcast
   */
  getAllPartitions(): number[] {
    return Array.from(this.partitions.keys());
  }

  /**
   * Get partition info
   */
  getPartitionInfo(partitionId: number): PartitionInfo | undefined {
    return this.partitions.get(partitionId);
  }

  private hashRoute(message: NetworkMessage): number {
    const key = message.headers['partitionKey'] || message.correlationId;
    const hash = this.simpleHash(key);
    const partitionIds = Array.from(this.partitions.keys());
    return partitionIds[hash % partitionIds.length];
  }

  private roundRobinRoute(): number {
    const partitionIds = Array.from(this.partitions.keys());
    return partitionIds[Math.floor(Math.random() * partitionIds.length)];
  }

  private simpleHash(str: string): number {
    let hash = 0;
    for (let i = 0; i < str.length; i++) {
      hash = ((hash << 5) - hash) + str.charCodeAt(i);
      hash = hash & hash;
    }
    return Math.abs(hash);
  }
}

export interface PartitionInfo {
  partitionId: number;
  operatorId: string;
  address: string;
  status: 'ACTIVE' | 'INACTIVE' | 'REBALANCING';
}

export enum RoutingStrategy {
  HASH = 'HASH',
  ROUND_ROBIN = 'ROUND_ROBIN',
  BROADCAST = 'BROADCAST',
}

/**
 * Service discovery for finding operator endpoints
 */
export class ServiceDiscovery {
  private services: Map<string, ServiceInfo> = new Map();
  private listeners: ServiceDiscoveryListener[] = [];

  /**
   * Register a service
   */
  register(serviceId: string, info: ServiceInfo): void {
    this.services.set(serviceId, info);
    this.notifyListeners({ type: 'registered', serviceId, info });
  }

  /**
   * Unregister a service
   */
  unregister(serviceId: string): void {
    const info = this.services.get(serviceId);
    this.services.delete(serviceId);
    if (info) {
      this.notifyListeners({ type: 'unregistered', serviceId, info });
    }
  }

  /**
   * Lookup a service
   */
  lookup(serviceId: string): ServiceInfo | undefined {
    return this.services.get(serviceId);
  }

  /**
   * Lookup by tags
   */
  lookupByTags(tags: string[]): ServiceInfo[] {
    const results: ServiceInfo[] = [];
    for (const service of this.services.values()) {
      if (tags.some(tag => service.tags.includes(tag))) {
        results.push(service);
      }
    }
    return results;
  }

  /**
   * Get all services
   */
  getAllServices(): ServiceInfo[] {
    return Array.from(this.services.values());
  }

  private notifyListeners(event: ServiceDiscoveryEvent): void {
    for (const listener of this.listeners) {
      listener.onServiceEvent(event);
    }
  }

  addListener(listener: ServiceDiscoveryListener): void {
    this.listeners.push(listener);
  }

  removeListener(listener: ServiceDiscoveryListener): void {
    const idx = this.listeners.indexOf(listener);
    if (idx >= 0) this.listeners.splice(idx, 1);
  }
}

export interface ServiceInfo {
  serviceId: string;
  name: string;
  address: string;
  port: number;
  tags: string[];
  metadata: Record<string, string>;
  healthCheckUrl?: string;
}

export interface ServiceDiscoveryListener {
  onServiceEvent(event: ServiceDiscoveryEvent): void;
}

export type ServiceDiscoveryEvent =
  | { type: 'registered'; serviceId: string; info: ServiceInfo }
  | { type: 'unregistered'; serviceId: string; info: ServiceInfo }
  | { type: 'updated'; serviceId: string; info: ServiceInfo };

/**
 * Load balancer for distributing work across replicas
 */
export class LoadBalancer {
  private replicas: Map<string, ReplicaInfo> = new Map();
  private strategy: LoadBalancingStrategy;

  constructor(strategy: LoadBalancingStrategy = LoadBalancingStrategy.LEAST_CONNECTIONS) {
    this.strategy = strategy;
  }

  /**
   * Register a replica
   */
  registerReplica(replicaId: string, info: ReplicaInfo): void {
    this.replicas.set(replicaId, info);
  }

  /**
   * Unregister a replica
   */
  unregisterReplica(replicaId: string): void {
    this.replicas.delete(replicaId);
  }

  /**
   * Select a replica based on load balancing strategy
   */
  select(): string | null {
    const replicaIds = Array.from(this.replicas.keys());
    if (replicaIds.length === 0) return null;

    switch (this.strategy) {
      case LoadBalancingStrategy.ROUND_ROBIN:
        return this.roundRobinSelect(replicaIds);
      case LoadBalancingStrategy.LEAST_CONNECTIONS:
        return this.leastConnectionsSelect();
      case LoadBalancingStrategy.WEIGHTED:
        return this.weightedSelect(replicaIds);
      case LoadBalancingStrategy.IP_HASH:
        return this.ipHashSelect(replicaIds);
      default:
        return replicaIds[0];
    }
  }

  private roundRobinSelect(replicas: string[]): string {
    // Simple round-robin
    const index = Math.floor(Math.random() * replicas.length);
    return replicas[index];
  }

  private leastConnectionsSelect(): string {
    let bestReplica: string | null = null;
    let minConnections = Infinity;

    for (const [replicaId, info] of this.replicas) {
      if (info.activeConnections < minConnections) {
        minConnections = info.activeConnections;
        bestReplica = replicaId;
      }
    }

    return bestReplica || Array.from(this.replicas.keys())[0];
  }

  private weightedSelect(replicas: string[]): string {
    const weightedReplicas: string[] = [];
    for (const [replicaId, info] of this.replicas) {
      for (let i = 0; i < info.weight; i++) {
        weightedReplicas.push(replicaId);
      }
    }
    return weightedReplicas[Math.floor(Math.random() * weightedReplicas.length)];
  }

  private ipHashSelect(replicas: string[]): string {
    // Would hash client IP
    return replicas[Math.floor(Math.random() * replicas.length)];
  }

  /**
   * Update replica metrics
   */
  updateReplicaMetrics(replicaId: string, metrics: ReplicaMetrics): void {
    const replica = this.replicas.get(replicaId);
    if (replica) {
      replica.metrics = metrics;
    }
  }
}

export interface ReplicaInfo {
  replicaId: string;
  address: string;
  port: number;
  weight: number;
  activeConnections: number;
  metrics: ReplicaMetrics;
}

export interface ReplicaMetrics {
  cpuUsage: number;
  memoryUsage: number;
  requestRate: number;
  errorRate: number;
  latencyP50: number;
  latencyP99: number;
}

export enum LoadBalancingStrategy {
  ROUND_ROBIN = 'ROUND_ROBIN',
  LEAST_CONNECTIONS = 'LEAST_CONNECTIONS',
  WEIGHTED = 'WEIGHTED',
  IP_HASH = 'IP_HASH',
  RANDOM = 'RANDOM',
}
