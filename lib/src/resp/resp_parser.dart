import 'resp_object.dart';
import 'resp_types.dart';

class RespToken {
  final RespType type;
  final dynamic content;

  RespToken({
    required this.type,
    required this.content,
  });
}

class RespParser {
  late String _source;
  var _current = 0;

  void _reset(String source) {
    _source = source;
    _current = 0;
  }

  RespObject parse(String source) {
    _reset(source);
    return _parseObject();
  }

  RespObject _parseObject() {
    final prefix = _advance();
    switch (prefix) {
      case '+':
        final line = _readLine();
        return RespSimpleString(line);
      case '-':
        final line = _readLine();
        return RespError(line);
      case ':':
        final line = _readLine();
        return RespInteger(int.parse(line));
      case r'$':
        final line = _readLine();
        final len = int.parse(line);
        if (len == -1) return RespBulkString(null);

        final start = _current;
        final end = start + len;
        final content = _source.substring(start, end);
        _current = end;
        _consumeCrlf();
        return RespBulkString(content);
      case '*':
        final line = _readLine();
        final len = int.parse(line);
        if (len == -1) return RespArray(null);

        final elements = <RespObject>[];
        for (var i = 0; i < len; i++) {
          elements.add(_parseObject());
        }
        return RespArray(elements);
      default:
        throw StateError('Unknown RESP prefix: $prefix');
    }
  }

  String _readLine() {
    final start = _current;
    while (_peek() != '\r') {
      _advance();
    }
    final line = _source.substring(start, _current);
    _consumeCrlf();
    return line;
  }

  void _consumeCrlf() {
    // Expect \r\n
    if (_peek() != '\r') {
      throw StateError('Expected CR, got: ${_peek()}');
    }
    _advance();
    if (_peek() != '\n') {
      throw StateError('Expected LF, got: ${_peek()}');
    }
    _advance();
  }

  String _peek() => _source[_current];

  String _advance() {
    _current++;
    return _source[_current - 1];
  }
}
