import 'dart:async';
import 'dart:io';
import 'package:async/async.dart';
import 'package:redis_dart/src/resp/resp_object.dart';

import 'redis_reply.dart';
import '../resp/resp_request.dart';
import '../utils/resp_utils.dart';

class RedisClient {
  late final String host;
  late final int port;
  late final Socket _socket;

  late final StreamQueue<RespObject> _queue;

  var _isConnected = false;
  var _isPubSubMode = false;

  bool get isConnected => _isConnected;

  /// Creates a stream-scoped helper for the given stream name.
  RedisStreamClient stream(String name) => RedisStreamClient(this, name);

  RedisClient._(this.host, this.port, this._socket) {
    _socket.setOption(SocketOption.tcpNoDelay, true);
    _queue = StreamQueue(_socket.transform(RespDecoder().decoder));
    _isConnected = true;
  }

  /// Connects to a Redis server
  static Future<RedisClient> connect(String host, [int port = 6379]) async {
    try {
      final socket = await Socket.connect(host, port);
      return RedisClient._(host, port, socket);
    } on SocketException catch (err) {
      throw _error('Can\'t connect to server: ${err.message}');
    }
  }

  /// Sends a Redis command to the server
  Future<RedisReply> command(String cmd, [List? args]) async {
    _socket.write(RespRequest([cmd, ...args ?? []]).serialize());

    final event = await _queue.next;
    return RedisReply(event);
  }

  /// SET - Set a key with a value
  Future<RedisReply> set(String key, value, {bool ifNotExists = false, Duration? expireIn}) async {
    final args = [key, '$value'];

    if (expireIn != null) args.addAll(['PX', '${expireIn.inMilliseconds}']);

    if (ifNotExists) args.add('NX');

    return command('SET', args);
  }

  /// SETEX - Set a key with a value, expire in [duration]
  Future<RedisReply> setex(String key, value, Duration duration) async {
    return command('PSETEX', [key, '${duration.inMilliseconds}', '$value']);
  }

  /// SETRANGE - Set value at offset of a key
  Future<RedisReply> setRange(String key, int offset, value) async {
    return command('SETRANGE', [key, '$offset', '$value']);
  }

  /// SETNX - Set a key with a value only if the key does not exist
  Future<RedisReply> setNotExists(String key, value) async {
    return command('SETNX', [key, '$value']);
  }

  /// MSET - Set a list of keys with a list of values
  Future<RedisReply> multiSet({
    required List<String> keys,
    required List values,
  }) async {
    if (keys.length != values.length) {
      throw _error('The number of keys must be equal to the number of values.');
    }

    final queryList = <String>[];
    for (var i = 0; i < keys.length; i++) {
      queryList.add(keys[i]);
      queryList.add('${values[i]}');
    }
    return command('MSET', queryList);
  }

  /// GET - Get a value from a key
  Future<RedisReply> get(String key) async {
    return command('GET', [key]);
  }

  /// GETRANGE - Get a range of a value of a key
  Future<RedisReply> getRange(String key, int start, int end) async {
    return command('GETRANGE', [key, '$start', '$end']);
  }

  /// MGET - Get a list of values from a list of keys
  Future<RedisReply> multiGet(List<String> keys) async {
    // final query = keys.join(' ');
    return command('MGET', keys);
  }

  /// DEL - Delete a key-value pair
  Future<RedisReply> delete(String key) async {
    return command('DEL', [key]);
  }

  /// FLUSHDB - Delete all the keys from the current database
  Future<RedisReply> deleteAllKeys() async {
    return command('FLUSHDB');
  }

  /// FLUSHALL - Delete all the keys from all databases
  Future<RedisReply> deleteAllDBs() async {
    return command('FLUSHALL');
  }

  /// EXISTS - Check if a key or list of keys exists
  Future<RedisReply> exists(String key, [List<String>? keys]) async {
    var query = '';
    if (keys != null) {
      query = keys.join(' ');
    }
    _socket.write(RespRequest(['EXISTS', key, query]));

    final event = await _queue.next;
    return RedisReply(event.content == 1 ? true : false);
  }

  /// KEYS - Get keys with pattern
  Future<RedisReply> keys(String pattern) async {
    return command('KEYS', [pattern]);
  }

  /// (KEYS *) - Get all keys
  Future<RedisReply> allKeys() async {
    return keys('*');
  }

  /// INCR - Increment a key
  Future<RedisReply> increment(String key) async {
    return command('INCR', [key]);
  }

  /// INCRBY - Increment a key with the amount
  Future<RedisReply> incrementBy(String key, int amount) async {
    return command('INCRBY', [key, '$amount']);
  }

  /// DECR - Decrements the key
  Future<RedisReply> decrement(String key) async {
    return command('DECR', [key]);
  }

  /// DECRBY - Decrements an integer by amout
  Future<RedisReply> decrementBy(String key, int amount) async {
    return command('DECRBY', [key, '$amount']);
  }

  /// APPEND - Appends a value to a key
  Future<RedisReply> append(String key, value) async {
    return command('APPEND', [key, '$value']);
  }

  /// STRLEN -  Gets the length of the value stored in the key
  Future<RedisReply> strlen(String key) async {
    return command('STRLEN', [key]);
  }

  /// EXPIRE - Expires a key with the timeout.
  Future<RedisReply> expire(String key, Duration timeout) async {
    return command('EXPIRE', [key, '${timeout.inSeconds}']);
  }

  /// EXPIREAT - Expires a key with a DateTime
  /// (e.g. await client.expireAt('num', DateTime(2021, 4, 18))
  Future<RedisReply> expireAt(String key, DateTime dateTime) async {
    return command('EXPIREAT', [key, '${dateTime.millisecondsSinceEpoch ~/ 1000}']);
  }

  /// HSET - Sets a Redis Hash (with a Dart Map)
  Future<RedisReply> setMap(String key, Map<String, dynamic> value) async {
    final queryList = <String>[];
    final fields = value.keys.toList();
    for (var i = 0; i < value.keys.length; i++) {
      queryList.add(fields[i]);
      queryList.add('${value[fields[i]]}');
    }
    return command('HSET', [key, ...queryList]);
  }

  /// HGETALL - Gets all the fields from a Hash (returning a Dart Map)
  Future<RedisReply> getMap(String key) async {
    _socket.write(RespRequest(['HGETALL', key]));

    final event = await _queue.next;
    var map = listToMap(event.toObject());
    return RedisReply(map);
  }

  /// HGET - Gets a Hash field
  Future<RedisReply> getField(String key, String field) async {
    return command('HGET', [key, '$field']);
  }

  /// HEXISTS - Checks if a Hash field exists
  Future<RedisReply> existsField(String key, String field) async {
    _socket.write(RespRequest(['HEXISTS', key, field]));

    final event = await _queue.next;
    print(event.content);
    return RedisReply(event.content == 1 ? true : false);
  }

  /// HDEL - Deletes a field from a Hash
  Future<RedisReply> deleteField(String key, String field, [List<String>? fields]) async {
    final _fields = fields?.map((f) => '$f').toList();
    return command('HDEL', [key, field, ..._fields ?? []]);
  }

  /// HINCRBY or HINCRBYFLOAT - Increments a field from a Hash (int or float)
  Future<RedisReply> incrementFieldBy(String key, String field, num value) async {
    if (value is int) return command('HINCRBY', [key, field, '$value']);
    return command('HINCRBYFLOAT', [key, field, '$value']);
  }

  /// HKEYS - Gets the keys of a Hash
  Future<RedisReply> mapKeys(String key) {
    return command('HKEYS', [key]);
  }

  /// HLEN - Gets the length of a Hash
  Future<RedisReply> mapLength(String key) {
    return command('HLEN', [key]);
  }

  /// HVALS - Gets the values of a Hash
  Future<RedisReply> mapValues(String key) async {
    return command('HVALS', [key]);
  }

  Future<RedisReply> hmget(String key, List<String> fields) async {
    return command('HMGET', [key, ...fields]);
  }

  /// LPUSH - Pushes a element or a list of them to the head (first)
  Future<RedisReply> pushFirst(String key, element, [List? elements]) async {
    if (element is List) {
      throw _error('You have to pass a single element before the list of the rest.\n');
    }
    final _elmts = elements?.map((e) => '$e').toList();
    return command('LPUSH', [key, '$element', ..._elmts ?? []]);
  }

  /// RPUSH - Pushes a element or a list of them to the tail (last)
  Future<RedisReply> pushLast(String key, element, [List? elements]) async {
    if (element is List) {
      throw _error('You have to pass a single element before the list of the rest.\n');
    }
    final _elmts = elements?.map((e) => '$e').toList();
    return command('RPUSH', [key, '$element', ..._elmts ?? []]);
  }

  /// LPOP - Pops the first element of a list (head)
  Future<RedisReply> popFirst(String key, [int? count]) async {
    if (count != null) return command('LPOP', [key, '$count']);
    return command('LPOP', [key]);
  }

  /// RPOP - Pops the last element of a list (tail)
  Future<RedisReply> popLast(String key, [int? count]) async {
    if (count != null) return command('RPOP', [key, '$count']);
    return command('RPOP', [key]);
  }

  /// LINDEX - Gets the element of a list at the index
  Future<RedisReply> elementAt(String key, int index) async {
    return command('LINDEX', [key, '$index']);
  }

  /// LINSERT BEFORE - Inserts in the list before a specified key
  Future<RedisReply> insertBefore(String key, before, value) async {
    return command('LINSERT', [key, 'BEFORE', '$before', '$value']);
  }

  /// LINSERT AFTER - Inserts in the list after a specified key
  Future<RedisReply> insertAfter(String key, after, value) async {
    return command('LINSERT', [key, 'AFTER', '$after', '$value']);
  }

  /// LLEN - Gets the list length
  Future<RedisReply> listLength(String key) async {
    return command('LLEN', [key]);
  }

  /// LRANGE - Gets a list in a range
  Future<RedisReply> listRange(String key, int start, int stop) async {
    return command('LRANGE', [key, '$start', '$stop']);
  }

  /// LTRIM - Trim a list in a range, [end] is inclusive.
  Future<RedisReply> ltrim(String key, int start, int end) async {
    return command('LTRIM', [key, '$start', '$end']);
  }

  /// SADD - Adds a member or more to a Set
  Future<RedisReply> addSet(String key, member, [List? members]) async {
    final _members = members?.map((e) => '$e').toList();
    return command('SADD', [key, '$member', ..._members ?? []]);
  }

  /// SMEMBERS - Gets the members of a Set
  Future<RedisReply> members(String key) async {
    return command('SMEMBERS', [key]);
  }

  /// SISMEMBER - Checks if a member exists in a Set
  Future<RedisReply> isMember(String key, member) async {
    return command('SISMEMBER', [key, '$member']);
  }

  /// SPOP - Pops a random member from a Set
  Future<RedisReply> popSet(String key, [int? count]) async {
    if (count != null) return command('SPOP $key $count');
    return command('SPOP $key');
  }

  /// SREM - Removes a member of a Set
  Future<RedisReply> removeMember(String key, member, [List? members]) async {
    final _members = members?.map((e) => '$e').toList();
    return command('SREM', [key, '$member', ..._members ?? []]);
  }

  /// TTL - Gets the Time To Live (ttl) of a key with expiry
  Future<RedisReply> timeToLive(String key) async {
    return command('TTL $key');
  }

  Future<Stream<PubSubEvent>> subscribe(List<String> channels) async {
    await command('SUBSCRIBE', channels);
    _isPubSubMode = true;
    return _getEvents();
  }

  Stream<PubSubEvent> _getEvents() async* {
    while (_isConnected && await _queue.hasNext) {
      try {
        final array = await _queue.next as RespArray;
        final list = array.toObject() as List;
        if (list.first == 'message') yield PubSubEvent(channel: list[1] as String, message: list[2] as String);
      } catch (_) {}
    }
  }

  Future<RedisReply> publish({required String channel, required String message}) =>
      command('PUBLISH', [channel, message]);

  Future<RedisReply> unsubscribe([List<String> channels = const []]) async {
    if (_isPubSubMode) {
      _socket.write(RespRequest(['UNSUBSCRIBE', ...channels]).serialize());
      _isPubSubMode = false;
      return RedisReply(true);
    }
    return command('UNSUBSCRIBE', channels);
  }

  /// XADD - Appends an entry to a stream.
  ///
  /// If [maxLength] is provided, uses `MAXLEN ~` (approximate) by default.
  /// Set [approximate] to false to use exact trimming (`MAXLEN =`).
  Future<RedisReply> xadd(
    String stream,
    Map<String, Object?> fields, {
    String id = '*',
    int? maxLength,
    bool approximate = true,
    bool createStream = true,
  }) async {
    final args = [
      stream,
      if (!createStream) 'NOMKSTREAM',
      if (maxLength != null) ...['MAXLEN', approximate ? '~' : '=', '$maxLength'],
      id,
      for (final entry in fields.entries) ...[entry.key, '${entry.value}'],
    ];

    return command('XADD', args);
  }

  /// XREAD - Reads entries from one or more streams.
  ///
  /// Provide [streams] as a map of streamKey -> lastId (e.g. `{'mystream': '$'}` or `{'mystream': '0-0'}`).
  /// Returns a typed view of the response.
  Future<List<RedisStream>> xread(
    Map<String, String> streams, {
    int? count,
    Duration? block,
  }) async {
    final args = [
      if (count != null) ...['COUNT', '$count'],
      if (block != null) ...['BLOCK', '${block.inMilliseconds}'],
      'STREAMS',
      ...streams.keys,
      ...streams.values,
    ];

    final reply = await command('XREAD', args);
    return RedisStream.parseMany(_replyValueOrThrow(reply));
  }

  /// XREAD - Convenience wrapper for reading a stream from the beginning.
  ///
  /// Equivalent to `XREAD STREAMS <stream> 0-0`.
  Future<List<RedisStream>> xreadFromStart(String stream, {int? count, Duration? block}) => 
    xread({stream: '0-0'}, count: count, block: block);

  /// XREAD - Listens for new entries forever.
  ///
  /// By default starts from the latest id (`$`). Use [startId] = `0-0` to read
  /// from the beginning. This method blocks indefinitely between new entries.
  Stream<StreamEntry> listenForStreamEntries(String stream, {String startId = r'$', int? count}) async* {
    var lastId = startId;
    while (_isConnected) {
      final results = await xread({stream: lastId}, count: count, block: Duration.zero);
      if (results.isEmpty) continue;

      for (final result in results) {
        for (final entry in result.entries) {
          lastId = entry.id;
          yield entry;
        }
      }
    }
  }

  /// XGROUP CREATE - Creates a consumer group.
  Future<RedisReply> xgroupCreate(String stream, String group, {String id = r'$', bool createStream = false}) async {
    final args = [
      'CREATE',
      stream,
      group,
      id,
      if (createStream) 'MKSTREAM',
    ];
    return command('XGROUP', args);
  }

  /// XREADGROUP - Reads entries from a consumer group.
  ///
  /// Use last id as `>` for new messages.
  Future<List<RedisStream>> xreadGroup(
    String group,
    String consumer,
    Map<String, String> streams, {
    int? count,
    Duration? block,
    bool noack = false,
  }) async {
    final args = [
      'GROUP',
      group,
      consumer,
      if (count != null) ...['COUNT', '$count'],
      if (block != null) ...['BLOCK', '${block.inMilliseconds}'],
      if (noack) 'NOACK',
      'STREAMS',
      ...streams.keys,
      ...streams.values,
    ];

    final reply = await command('XREADGROUP', args);
    return RedisStream.parseMany(_replyValueOrThrow(reply));
  }

  /// XACK - Acknowledges one or more entries in a consumer group.
  Future<RedisReply> xack(String stream, String group, List<String> ids) async {
    return command('XACK', [stream, group, ...ids]);
  }

  /// XRANGE - Lists entries in a stream within a range.
  Future<List<StreamEntry>> xrange(
    String stream, {
    String start = '-',
    String end = '+',
    int? count,
  }) async {
    final args = [
      stream,
      start,
      end,
      if (count != null) ...['COUNT', '$count'],
    ];

    final reply = await command('XRANGE', args);
    return StreamEntry.parseMany(_replyValueOrThrow(reply));
  }

  /// XRANGE - Convenience wrapper for reading a whole stream (or first [count] entries).
  Future<List<StreamEntry>> xrangeAll(
    String stream, {
    int? count,
  }) =>
      xrange(stream, start: '-', end: '+', count: count);

  /// XRANGE - Convenience wrapper for reading entries starting at [startId].
  ///
  /// [startId] is typically an entry id like `1699999999999-0`.
  Future<List<StreamEntry>> xrangeFrom(
    String stream, {
    required String startId,
    String endId = '+',
    int? count,
  }) =>
      xrange(stream, start: startId, end: endId, count: count);

  /// XRANGE - Convenience wrapper for reading entries up to [endId].
  Future<List<StreamEntry>> xrangeTo(
    String stream, {
    String startId = '-',
    required String endId,
    int? count,
  }) =>
      xrange(stream, start: startId, end: endId, count: count);

  /// XRANGE - Convenience wrapper for reading the last [count] entries.
  ///
  /// Returned in the same order as `XRANGE` (oldest -> newest within the last [count]).
  Future<List<StreamEntry>> xrangeLast(
    String stream, {
    required int count,
  }) async {
    final reversed = await xrevrange(stream, end: '+', start: '-', count: count);
    return reversed.reversed.toList();
  }

  /// XREVRANGE - Lists entries in a stream within a range, in reverse order.
  Future<List<StreamEntry>> xrevrange(
    String stream, {
    String end = '+',
    String start = '-',
    int? count,
  }) async {
    final args = [
      stream,
      end,
      start,
      if (count != null) ...['COUNT', '$count'],
    ];

    final reply = await command('XREVRANGE', args);
    return StreamEntry.parseMany(_replyValueOrThrow(reply));
  }

  /// XREVRANGE - Convenience wrapper for reading a whole stream in reverse order.
  Future<List<StreamEntry>> xrevrangeAll(
    String stream, {
    int? count,
  }) =>
      xrevrange(stream, end: '+', start: '-', count: count);

  /// XREVRANGE - Convenience wrapper for reading the newest [count] entries (newest -> oldest).
  Future<List<StreamEntry>> xrevrangeLast(
    String stream, {
    required int count,
  }) =>
      xrevrange(stream, end: '+', start: '-', count: count);

  /// XLEN - Returns the number of entries inside a stream.
  Future<RedisReply> xlen(String stream) => command('XLEN', [stream]);

  /// XDEL - Deletes one or more entries from a stream.
  Future<RedisReply> xdel(String stream, List<String> ids) async {
    return command('XDEL', [stream, ...ids]);
  }

  /// XTRIM - Trims a stream by max length.
  Future<RedisReply> xtrim(
    String stream, {
    required int maxLen,
    bool approximate = true,
  }) async {
    return command('XTRIM', [stream, 'MAXLEN', approximate ? '~' : '=', '$maxLen']);
  }

  /// XPENDING - Returns information about pending messages.
  ///
  /// This is the summary form: `XPENDING <stream> <group>`.
  Future<StreamPendingSummary> xpendingSummary(String stream, String group) async {
    final reply = await command('XPENDING', [stream, group]);
    return StreamPendingSummary.parse(_replyValueOrThrow(reply));
  }

  /// XPENDING - Returns details about pending messages in a range.
  ///
  /// This is the range form: `XPENDING <stream> <group> <start> <end> <count> [consumer]`.
  Future<List<StreamPendingEntry>> xpendingRange(
    String stream,
    String group, {
    String start = '-',
    String end = '+',
    int count = 10,
    String? consumer,
  }) async {
    final args = [
      stream,
      group,
      start,
      end,
      '$count',
      if (consumer != null) consumer,
    ];
    final reply = await command('XPENDING', args);
    return StreamPendingEntry.parseMany(_replyValueOrThrow(reply));
  }

  /// XCLAIM - Transfers ownership of pending messages to another consumer.
  ///
  /// Returns claimed entries.
  Future<List<StreamEntry>> xclaim(
    String stream,
    String group,
    String consumer,
    Duration minIdleTime,
    List<String> ids, {
    Duration? idle,
    DateTime? time,
    int? retryCount,
    bool force = false,
  }) async {
    final args = [
      stream,
      group,
      consumer,
      '${minIdleTime.inMilliseconds}',
      ...ids,
      if (idle != null) ...['IDLE', '${idle.inMilliseconds}'],
      if (time != null) ...['TIME', '${time.millisecondsSinceEpoch}'],
      if (retryCount != null) ...['RETRYCOUNT', '$retryCount'],
      if (force) 'FORCE',
    ];

    final reply = await command('XCLAIM', args);
    return StreamEntry.parseMany(_replyValueOrThrow(reply));
  }

  /// XCLAIM ... JUSTID
  ///
  /// Returns only claimed ids.
  Future<List<String>> xclaimIds(
    String stream,
    String group,
    String consumer,
    Duration minIdleTime,
    List<String> ids, {
    Duration? idle,
    DateTime? time,
    int? retryCount,
    bool force = false,
  }) async {
    final args = [
      stream,
      group,
      consumer,
      '${minIdleTime.inMilliseconds}',
      ...ids,
      if (idle != null) ...['IDLE', '${idle.inMilliseconds}'],
      if (time != null) ...['TIME', '${time.millisecondsSinceEpoch}'],
      if (retryCount != null) ...['RETRYCOUNT', '$retryCount'],
      if (force) 'FORCE',
      'JUSTID',
    ];

    final reply = await command('XCLAIM', args);
    final v = _replyValueOrThrow(reply);
    if (v == null) return const [];
    if (v is! List) throw StateError('Expected list for XCLAIM JUSTID, got: ${v.runtimeType}');
    return v.map((e) => '$e').toList();
  }

  /// XAUTOCLAIM - Claims pending messages for a consumer.
  ///
  /// Returns a structured result including the next start id.
  Future<StreamAutoClaimResult> xautoclaim(
    String stream,
    String group,
    String consumer,
    Duration minIdleTime,
    String start, {
    int? count,
    bool justId = false,
  }) async {
    final args = [
      stream,
      group,
      consumer,
      '${minIdleTime.inMilliseconds}',
      start,
      if (count != null) ...['COUNT', '$count'],
      if (justId) 'JUSTID',
    ];
    final reply = await command('XAUTOCLAIM', args);
    return StreamAutoClaimResult.parse(_replyValueOrThrow(reply), justId: justId);
  }

  /// XINFO STREAM
  Future<Map<String, dynamic>> xinfoStream(
    String stream, {
    bool full = false,
    int? count,
  }) async {
    final args = [
      'STREAM',
      stream,
      if (full) 'FULL',
      if (full && count != null) ...['COUNT', '$count'],
    ];
    final reply = await command('XINFO', args);
    return _toStringKeyMap(_replyValueOrThrow(reply));
  }

  /// XINFO STREAM - Returns a typed wrapper around the response.
  Future<StreamInfo> xinfoStreamInfo(
    String stream, {
    bool full = false,
    int? count,
  }) async {
    final raw = await xinfoStream(stream, full: full, count: count);
    return StreamInfo(raw);
  }

  /// XINFO GROUPS
  Future<List<Map<String, dynamic>>> xinfoGroups(String stream) async {
    final reply = await command('XINFO', ['GROUPS', stream]);
    final v = _replyValueOrThrow(reply);
    if (v == null) return const [];
    if (v is! List) throw StateError('Expected list for XINFO GROUPS, got: ${v.runtimeType}');
    return v.map((e) => _toStringKeyMap(e)).toList();
  }

  /// XINFO GROUPS - Typed wrapper.
  Future<List<StreamGroupInfo>> xinfoGroupsInfo(String stream) async {
    final raw = await xinfoGroups(stream);
    return raw.map((m) => StreamGroupInfo(m)).toList();
  }

  /// XINFO CONSUMERS
  Future<List<Map<String, dynamic>>> xinfoConsumers(String stream, String group) async {
    final reply = await command('XINFO', ['CONSUMERS', stream, group]);
    final v = _replyValueOrThrow(reply);
    if (v == null) return const [];
    if (v is! List) throw StateError('Expected list for XINFO CONSUMERS, got: ${v.runtimeType}');
    return v.map((e) => _toStringKeyMap(e)).toList();
  }

  /// XINFO CONSUMERS - Typed wrapper.
  Future<List<StreamConsumerInfo>> xinfoConsumersInfo(String stream, String group) async {
    final raw = await xinfoConsumers(stream, group);
    return raw.map((m) => StreamConsumerInfo(m)).toList();
  }

  /// XGROUP DESTROY
  Future<RedisReply> xgroupDestroy(String stream, String group) async {
    return command('XGROUP', ['DESTROY', stream, group]);
  }

  /// XGROUP DELCONSUMER
  Future<RedisReply> xgroupDelConsumer(String stream, String group, String consumer) async {
    return command('XGROUP', ['DELCONSUMER', stream, group, consumer]);
  }

  /// XGROUP SETID
  Future<RedisReply> xgroupSetId(String stream, String group, String id) async {
    return command('XGROUP', ['SETID', stream, group, id]);
  }

  /// XGROUP CREATECONSUMER
  Future<RedisReply> xgroupCreateConsumer(String stream, String group, String consumer) async {
    return command('XGROUP', ['CREATECONSUMER', stream, group, consumer]);
  }

  /// Closes the connection
  Future<void> close({bool immediate = false}) async {
    if (_isConnected) {
      _isConnected = false;
      _isPubSubMode = false;

      try {
        await _queue.cancel(immediate: immediate);
      } finally {
        if (immediate) {
          try {
            _socket.destroy();
          } catch (_) {}
        } else {
          try {
            await _socket.close();
          } catch (_) {}
        }
      }
    }
  }

  static Error _error(String msg) {
    return _RedisConnectionError(msg);
  }
}

/// Convenience wrapper for interacting with a single Redis stream.
class RedisStreamClient {
  final RedisClient _client;
  final String name;

  RedisStreamClient(this._client, this.name);

  /// XADD - Appends an entry to this stream.
  Future<RedisReply> add(
    Map<String, Object?> fields, {
    String id = '*',
    int? maxLength,
    bool approximate = true,
    bool createStream = true,
  }) {
    return _client.xadd(
      name,
      fields,
      id: id,
      maxLength: maxLength,
      approximate: approximate,
      createStream: createStream,
    );
  }

  /// XREAD - Streams entries from this stream forever.
  Stream<StreamEntry> entries({String startId = r'$', int? count}) {
    return _client.listenForStreamEntries(name, startId: startId, count: count);
  }

  /// Streams entries from this stream in batches.
  ///
  /// The entry matching [eventId] is excluded. When [end] is provided, only
  /// entries whose id timestamp is less than or equal to [end] are returned.
  Stream<List<StreamEntry>> entriesFrom(String eventId, {required int batchCount, DateTime? end, 
    bool exclusive = true}) async* {

    if (batchCount <= 0) throw ArgumentError.value(batchCount, 'batchCount', 'must be greater than zero');

    final endId = end == null ? '+' : '${end.millisecondsSinceEpoch}';
    var startId = exclusive ? '($eventId' : eventId;

    while (true) {
      final entries = await _client.xrange(name, start: startId, end: endId, count: batchCount);
      if (entries.isEmpty) break;

      startId = '(${entries.last.id}';
      yield entries;
    }
  }

  /// XREAD - Reads entries from this stream.
  Future<List<RedisStream>> read({String startId = r'$', int? count, Duration? block}) {
    return _client.xread({name: startId}, count: count, block: block);
  }

  /// XREAD - Reads entries from the beginning of this stream.
  Future<List<RedisStream>> readFromStart({int? count, Duration? block}) {
    return _client.xread({name: '0-0'}, count: count, block: block);
  }

  /// XRANGE - Lists entries in this stream within a range.
  Future<List<StreamEntry>> range({String start = '-', String end = '+', int? count}) {
    return _client.xrange(name, start: start, end: end, count: count);
  }

  /// XRANGE - Reads a whole stream (or first [count] entries).
  Future<List<StreamEntry>> rangeAll({int? count}) {
    return _client.xrangeAll(name, count: count);
  }

  /// XRANGE - Reads entries starting at [startId].
  Future<List<StreamEntry>> rangeFrom({required String startId, String endId = '+', int? count}) {
    return _client.xrangeFrom(name, startId: startId, endId: endId, count: count);
  }

  /// XRANGE - Reads entries up to [endId].
  Future<List<StreamEntry>> rangeTo({String startId = '-', required String endId, int? count}) {
    return _client.xrangeTo(name, startId: startId, endId: endId, count: count);
  }

  /// XRANGE - Reads the last [count] entries (oldest -> newest within the last [count]).
  Future<List<StreamEntry>> rangeLast({required int count}) {
    return _client.xrangeLast(name, count: count);
  }

  /// XREVRANGE - Lists entries in this stream within a range, in reverse order.
  Future<List<StreamEntry>> reverseRange({String end = '+', String start = '-', int? count}) {
    return _client.xrevrange(name, end: end, start: start, count: count);
  }

  /// XREVRANGE - Reads a whole stream in reverse order.
  Future<List<StreamEntry>> reverseRangeAll({int? count}) {
    return _client.xrevrangeAll(name, count: count);
  }

  /// XREVRANGE - Reads the newest [count] entries (newest -> oldest).
  Future<List<StreamEntry>> reverseRangeLast({required int count}) {
    return _client.xrevrangeLast(name, count: count);
  }

  /// XLEN - Returns the number of entries inside this stream.
  Future<RedisReply> length() => _client.xlen(name);

  /// XDEL - Deletes one or more entries from this stream.
  Future<RedisReply> deleteEntries(List<String> ids) => _client.xdel(name, ids);

  /// DEL - Deletes this stream key.
  Future<RedisReply> delete() => _client.delete(name);

  /// XTRIM - Trims this stream by max length.
  Future<RedisReply> trim({required int maxLen, bool approximate = true}) {
    return _client.xtrim(name, maxLen: maxLen, approximate: approximate);
  }

  /// XINFO STREAM - Returns raw stream info.
  Future<Map<String, dynamic>> info({bool full = false, int? count}) {
    return _client.xinfoStream(name, full: full, count: count);
  }

  /// XINFO STREAM - Returns typed stream info.
  Future<StreamInfo> infoTyped({bool full = false, int? count}) {
    return _client.xinfoStreamInfo(name, full: full, count: count);
  }

  /// XGROUP CREATE - Creates a consumer group and returns a handle.
  Future<ConsumerGroup> createGroup(
    String group, {
    String id = r'$',
    bool createStream = false,
  }) async {
    await _client.xgroupCreate(name, group, id: id, createStream: createStream);
    return ConsumerGroup(_client, name, group);
  }

  /// XINFO GROUPS
  Future<List<Map<String, dynamic>>> groupsInfo() => _client.xinfoGroups(name);

  /// XINFO GROUPS - Typed wrapper.
  Future<List<StreamGroupInfo>> groupsInfoTyped() => _client.xinfoGroupsInfo(name);
}

/// Convenience wrapper for interacting with a Redis consumer group.
class ConsumerGroup {
  final RedisClient _client;
  final String stream;
  final String name;

  ConsumerGroup(this._client, this.stream, this.name);

  /// XACK - Acknowledges one or more entries in this consumer group.
  Future<RedisReply> ack(List<String> ids) => _client.xack(stream, name, ids);

  /// XPENDING - Returns information about pending messages (summary form).
  Future<StreamPendingSummary> pendingSummary() => _client.xpendingSummary(stream, name);

  /// XPENDING - Returns details about pending messages in a range.
  Future<List<StreamPendingEntry>> pendingRange({
    String start = '-',
    String end = '+',
    int count = 10,
    String? consumer,
  }) {
    return _client.xpendingRange(stream, name, start: start, end: end, count: count, consumer: consumer);
  }

  /// XGROUP DESTROY
  Future<RedisReply> destroy() => _client.xgroupDestroy(stream, name);

  /// XGROUP DELCONSUMER
  Future<RedisReply> deleteConsumer(String consumer) => _client.xgroupDelConsumer(stream, name, consumer);

  /// XGROUP SETID
  Future<RedisReply> setId(String id) => _client.xgroupSetId(stream, name, id);

  /// XGROUP CREATECONSUMER
  Future<Consumer> createConsumer(String consumer) async {
    await _client.xgroupCreateConsumer(stream, name, consumer);
    return Consumer(_client, stream, name, consumer);
  }

  /// XINFO CONSUMERS
  Future<List<Map<String, dynamic>>> consumersInfo() => _client.xinfoConsumers(stream, name);

  /// XINFO CONSUMERS - Typed wrapper.
  Future<List<StreamConsumerInfo>> consumersInfoTyped() => _client.xinfoConsumersInfo(stream, name);
}

/// Convenience wrapper for interacting with a single consumer in a group.
class Consumer {
  final RedisClient _client;
  final String stream;
  final String group;
  final String name;

  Consumer(this._client, this.stream, this.group, this.name);

  /// XREADGROUP - Reads entries for this consumer.
  Future<List<RedisStream>> read({
    String startId = '>',
    int? count,
    Duration? block,
    bool noack = false,
  }) {
    return _client.xreadGroup(group, name, {stream: startId}, count: count, block: block, noack: noack);
  }

  /// XCLAIM - Transfers ownership of pending messages to this consumer.
  Future<List<StreamEntry>> claim(
    Duration minIdleTime,
    List<String> ids, {
    Duration? idle,
    DateTime? time,
    int? retryCount,
    bool force = false,
  }) {
    return _client.xclaim(
      stream,
      group,
      name,
      minIdleTime,
      ids,
      idle: idle,
      time: time,
      retryCount: retryCount,
      force: force,
    );
  }

  /// XCLAIM ... JUSTID
  Future<List<String>> claimIds(
    Duration minIdleTime,
    List<String> ids, {
    Duration? idle,
    DateTime? time,
    int? retryCount,
    bool force = false,
  }) {
    return _client.xclaimIds(
      stream,
      group,
      name,
      minIdleTime,
      ids,
      idle: idle,
      time: time,
      retryCount: retryCount,
      force: force,
    );
  }

  /// XAUTOCLAIM - Claims pending messages for this consumer.
  Future<StreamAutoClaimResult> autoClaim({
    Duration minIdleTime = const Duration(milliseconds: 0),
    String start = '0-0',
    int? count,
    bool justId = false,
  }) {
    return _client.xautoclaim(
      stream,
      group,
      name,
      minIdleTime,
      start,
      count: count,
      justId: justId,
    );
  }
}

class PubSubEvent {
  final String channel;
  final String message;

  PubSubEvent({required this.channel, required this.message});
}

class _RedisConnectionError extends Error {
  _RedisConnectionError(this.msg);
  final String msg;

  @override
  String toString() => msg;
}

class StreamEntry {
  final String id;
  final Map<String, dynamic> fields;

  StreamEntry({required this.id, required this.fields});

  static List<StreamEntry> parseMany(dynamic value) {
    if (value == null) return const [];
    if (value is! List) throw StateError('Expected list for stream entries, got: ${value.runtimeType}');

    return value.map((e) => StreamEntry.parse(e)).toList();
  }

  static StreamEntry parse(dynamic value) {
    // Entry format: [id, [field, value, field, value, ...]]
    if (value is! List || value.length != 2) {
      throw StateError('Invalid stream entry format: $value');
    }

    final id = '${value[0]}';
    final rawFields = value[1];

    if (rawFields == null) {
      return StreamEntry(id: id, fields: const {});
    }
    if (rawFields is! List) {
      throw StateError('Invalid stream entry fields format: $value');
    }

    final map = <String, dynamic>{};
    for (var i = 0; i + 1 < rawFields.length; i += 2) {
      map['${rawFields[i]}'] = rawFields[i + 1];
    }

    return StreamEntry(id: id, fields: map);
  }
}

class RedisStream {
  final String name;
  final List<StreamEntry> entries;

  RedisStream({required this.name, required this.entries});

  static List<RedisStream> parseMany(dynamic value) {
    // XREAD/XREADGROUP returns null when no entries are available (e.g. BLOCK timeout)
    if (value == null) return const [];
    if (value is! List) throw StateError('Expected list for stream read result, got: ${value.runtimeType}');

    return value.map((e) => RedisStream.parse(e)).toList();
  }

  static RedisStream parse(dynamic value) {
    // Format: [streamKey, [[id, [field, value, ...]], ...]]
    if (value is! List || value.length != 2) {
      throw StateError('Invalid XREAD result format: $value');
    }

    final name = '${value[0]}';
    final rawEntries = value[1];
    final entries = StreamEntry.parseMany(rawEntries);

    return RedisStream(name: name, entries: entries);
  }
}

class StreamPendingSummary {
  final int count;
  final String? minId;
  final String? maxId;
  final Map<String, int> consumers;

  StreamPendingSummary({
    required this.count,
    required this.minId,
    required this.maxId,
    required this.consumers,
  });

  static StreamPendingSummary parse(dynamic value) {
    // Format: [count, minId, maxId, [[consumer, count], ...]]
    if (value is! List || value.length != 4) {
      throw StateError('Invalid XPENDING summary format: $value');
    }

    final count = _toInt(value[0]);
    final minId = value[1]?.toString();
    final maxId = value[2]?.toString();

    final consumers = <String, int>{};
    final rawConsumers = value[3];
    if (rawConsumers is List) {
      for (final c in rawConsumers) {
        if (c is List && c.length >= 2) {
          consumers['${c[0]}'] = _toInt(c[1]);
        }
      }
    }

    return StreamPendingSummary(count: count, minId: minId, maxId: maxId, consumers: consumers);
  }
}

class StreamPendingEntry {
  final String id;
  final String consumer;
  final int idleMs;
  final int deliveries;

  StreamPendingEntry({
    required this.id,
    required this.consumer,
    required this.idleMs,
    required this.deliveries,
  });

  static List<StreamPendingEntry> parseMany(dynamic value) {
    if (value == null) return const [];
    if (value is! List) throw StateError('Expected list for XPENDING range, got: ${value.runtimeType}');
    return value.map((e) => StreamPendingEntry.parse(e)).toList();
  }

  static StreamPendingEntry parse(dynamic value) {
    // Format: [id, consumer, idleMs, deliveries]
    if (value is! List || value.length < 4) {
      throw StateError('Invalid XPENDING range entry format: $value');
    }

    return StreamPendingEntry(
      id: '${value[0]}',
      consumer: '${value[1]}',
      idleMs: _toInt(value[2]),
      deliveries: _toInt(value[3]),
    );
  }
}

class StreamAutoClaimResult {
  final String nextStart;
  final List<StreamEntry> entries;
  final List<String> ids;
  final List<String> deletedIds;

  StreamAutoClaimResult({
    required this.nextStart,
    required this.entries,
    required this.ids,
    required this.deletedIds,
  });

  static StreamAutoClaimResult parse(dynamic value, {required bool justId}) {
    // Redis returns: [nextStartId, entriesOrIds, deletedIds?]
    if (value is! List || value.length < 2) {
      throw StateError('Invalid XAUTOCLAIM format: $value');
    }

    final nextStart = '${value[0]}';
    final second = value[1];

    final entries = <StreamEntry>[];
    final ids = <String>[];

    if (justId) {
      if (second is List) {
        ids.addAll(second.map((e) => '$e'));
      }
    } else {
      entries.addAll(StreamEntry.parseMany(second));
    }

    final deletedIds = <String>[];
    if (value.length >= 3) {
      final third = value[2];
      if (third is List) {
        deletedIds.addAll(third.map((e) => '$e'));
      }
    }

    return StreamAutoClaimResult(nextStart: nextStart, entries: entries, ids: ids, deletedIds: deletedIds);
  }
}

class StreamInfo {
  final Map<String, dynamic> raw;

  StreamInfo(this.raw);

  int get length => _toInt(raw['length']);
  String? get lastGeneratedId => raw['last-generated-id']?.toString();
  String? get firstEntryId =>
      raw['first-entry'] is List ? (raw['first-entry'] as List).first?.toString() : raw['first-entry']?.toString();
  String? get lastEntryId =>
      raw['last-entry'] is List ? (raw['last-entry'] as List).first?.toString() : raw['last-entry']?.toString();
}

class StreamGroupInfo {
  final Map<String, dynamic> raw;

  StreamGroupInfo(this.raw);

  String get name => raw['name']?.toString() ?? '';
  int get consumers => _toInt(raw['consumers']);
  int get pending => _toInt(raw['pending']);
  String? get lastDeliveredId => raw['last-delivered-id']?.toString();
  int get entriesRead => _toInt(raw['entries-read'], defaultValue: -1);
  int get lag => _toInt(raw['lag'], defaultValue: -1);
}

class StreamConsumerInfo {
  final Map<String, dynamic> raw;

  StreamConsumerInfo(this.raw);

  String get name => raw['name']?.toString() ?? '';
  int get pending => _toInt(raw['pending']);
  Duration get idleT => Duration(milliseconds: _toInt(raw['idle']));
}

Map<String, dynamic> _toStringKeyMap(dynamic value) {
  if (value == null) return const {};
  if (value is Map) {
    return value.map((k, v) => MapEntry('$k', v));
  }
  if (value is! List) {
    throw StateError('Expected list/map for key/value pairs, got: ${value.runtimeType}');
  }
  final map = <String, dynamic>{};
  for (var i = 0; i + 1 < value.length; i += 2) {
    map['${value[i]}'] = value[i + 1];
  }
  return map;
}

int _toInt(dynamic value, {int defaultValue = 0}) {
  if (value == null) return defaultValue;
  if (value is int) return value;
  if (value is num) return value.toInt();
  if (value is String) return int.tryParse(value) ?? defaultValue;
  return int.tryParse(value.toString()) ?? defaultValue;
}

dynamic _replyValueOrThrow(RedisReply reply) {
  final v = reply.value;
  if (v is Exception) throw v;
  return v;
}
