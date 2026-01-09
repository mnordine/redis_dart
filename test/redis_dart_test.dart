import 'package:redis_dart/redis_dart.dart';
import 'package:test/test.dart';

void main() {
  late RedisClient client;

  setUp(() async {
    client = await RedisClient.connect('localhost');
  });

  tearDown(() async {
    await client.close();
  });

  test('Connection test', () async {
    var res = await client.get('key');

    expect(res.value, equals(null));
  });

  test('Set test', () async {
    var res = await client.set('key', 'value');

    expect(res.value, equals('OK'));
    await client.delete('key');
  });

  test('Get test', () async {
    await client.set('key', 'value');
    var res = await client.get('key');

    expect(res.value, equals('value'));
    await client.delete('key');
  });

  test('List test', () async {
    await client.pushLast('a', 0);
    var res = await client.popFirst('a');

    expect(res.value, equals('0'));
    await client.delete('a');
  });

  test('Hash test', () async {
    await client.setMap('map', {'two': 2});
    var res = await client.getMap('map');

    expect(int.parse(res.value['two']), equals(2));
    await client.delete('map');
  });

  test('long json', () async {
    final data = <String, String>{};
    for (var i = 0; i < 10000; i++) {
      data['kasdklfjdsaklfjkdfsajfjsakdfjklasdf-$i'] = 'somasdlkfjdskalfjaksdfjklasdfjkfjksadfjaksldfjfjs-$i';
    }

    await client.setMap('test-map', data);

    final blah = (await client.getMap('test-map')).value as Map;
    final key = 'kasdklfjdsaklfjkdfsajfjsakdfjklasdf-9999';
    expect(blah[key], equals(data[key]));
  });

  test('Pub/sub works', () async {
    const channels = ['test'];
    var count = 0;
    final subClient = await RedisClient.connect('localhost');
    final stream = await subClient.subscribe(channels);
    final sub = stream.listen((_) => count++);

    await client.publish(channel: 'test', message: 'hi');
    await client.publish(channel: 'test', message: 'there');

    // Need to wait a bit for all the messages to be received.
    await Future.delayed(const Duration(milliseconds: 50));

    await subClient.unsubscribe(channels);
    await subClient.close();
    await sub.cancel();

    expect(count, equals(2));
  });

  test('Streams basic works', () async {
    final stream = client.stream('test-stream');

    // Add entries
    final id1 = (await stream.add({'a': 1, 'b': 'two'})).value as String;
    final id2 = (await stream.add({'a': 2, 'b': 'three'})).value as String;

    // Range read
    final entries = await stream.range(start: '-', end: '+');
    expect(entries.length, greaterThanOrEqualTo(2));
    expect(entries.any((e) => e.id == id1), isTrue);
    expect(entries.any((e) => e.id == id2), isTrue);

    // Convenience helper
    final lastOne = await stream.rangeLast(count: 1);
    expect(lastOne.length, equals(1));

    // XREAD from the beginning should include both
    final read = await stream.readFromStart();
    final flattened = read.expand((r) => r.entries).toList();
    expect(flattened.any((e) => e.id == id1), isTrue);
    expect(flattened.any((e) => e.id == id2), isTrue);
  });

  test('Streams listenForStreamEntries works', () async {
    final stream = client.stream('test-stream-listen');

    await stream.delete();

    final listenClient = await RedisClient.connect('localhost');
    final listenStream = listenClient.stream(stream.name);
    final firstEntry = listenStream.entries().first;

    await Future.delayed(Duration.zero);

    final id = (await stream.add({'k': 'v'})).value as String;

    final entry = await firstEntry.timeout(const Duration(seconds: 2));
    expect(entry.id, equals(id));
    expect(entry.fields['k'], equals('v'));

    await listenClient.close();
    await stream.delete();
  });

  test('Streams groups pending/claim works', () async {
    final stream = client.stream('test-stream-group');
    const group = 'g1';
    const c1 = 'c1';
    const c2 = 'c2';

    // Clean slate
    await stream.delete();

    // Create group on an empty stream
      final consumerGroup = await stream.createGroup(group, id: '0-0', createStream: true);
      final consumer = await consumerGroup.createConsumer(c1);

    final id = (await stream.add({'k': 'v'})).value as String;

    // Read via group (creates a pending entry for c1)
      final read = await consumer.read(count: 1);
    final entries = read.expand((r) => r.entries).toList();
    expect(entries, isNotEmpty);
    expect(entries.first.id, equals(id));

    final summary1 = await consumerGroup.pendingSummary();
    expect(summary1.count, greaterThanOrEqualTo(1));

    final pending = await consumerGroup.pendingRange(start: '-', end: '+', count: 10);
    expect(pending.any((p) => p.id == id && p.consumer == c1), isTrue);

    // Claim to c2
      final claimConsumer = await consumerGroup.createConsumer(c2);
      final claimed = await claimConsumer.claim(Duration.zero, [id], force: true);
    expect(claimed.any((e) => e.id == id), isTrue);

    // Ack clears the pending
    await consumerGroup.ack([id]);
    final summary2 = await consumerGroup.pendingSummary();
    expect(summary2.count, equals(0));

    // Cleanup
    await consumerGroup.destroy();
    await stream.delete();
  });

  test('Streams autoclaim works (if supported)', () async {
    final stream = client.stream('test-stream-autoclaim');
    await stream.delete();

    final group = await stream.createGroup('g1', id: '0-0', createStream: true);
    final consumer = await group.createConsumer('c1');

    final id = (await stream.add({'k': 'v'})).value as String;

    // Create a pending entry for c1
    await consumer.read(count: 1);

    try {
      final claimConsumer = await group.createConsumer('c2');
      final res = await claimConsumer.autoClaim(count: 10, justId: true);
      expect(res.ids.contains(id) || res.entries.any((e) => e.id == id), isTrue);
      await group.ack([id]);
    } on Exception catch (e) {
      // Older Redis versions (< 6.2) won't have XAUTOCLAIM.
      final msg = e.toString().toLowerCase();
      if (msg.contains('unknown command') && msg.contains('xautoclaim')) {
        return;
      }
      rethrow;
    } finally {
      await group.destroy();
      await stream.delete();
    }
  });
}
