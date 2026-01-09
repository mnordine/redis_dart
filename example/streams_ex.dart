import 'package:redis_dart/redis_dart.dart';

Future<void> main() async {
  final client = await RedisClient.connect('localhost');

  final stream = client.stream('mystream'); 

  // Add a couple entries
  final id1 = (await stream.add({'type': 'greeting', 'msg': 'hello'})).value;
  final id2 = (await stream.add({'type': 'greeting', 'msg': 'world'})).value;

  print('Added: $id1, $id2');

  // Read from the beginning
  final range = await stream.range(start: '0-0');
  for (final r in range) {
    print('Entry: ${r.id}');
    for (final e in r.fields.entries) {
      print('${e.key} -> ${e.value}');
    }
  }

  await client.close();
}
