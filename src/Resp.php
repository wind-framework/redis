<?php

namespace Wind\Redis;

/**
 * Minimal RESP (Redis serialization protocol) frame parser.
 *
 * Shared by the client's packet-size probe (Redis::bytes(), length only) and the
 * reply decoder (Command::decode(), values built) so that both walk identical
 * grammar and cannot drift apart.
 */
final class Resp
{

    /**
     * Maximum RESP array nesting accepted by the parser.
     */
    public const MAX_DEPTH = 64;

    /**
     * Parse one RESP value starting at $offset.
     *
     * Return value:
     *   0   buffer incomplete, need more data
     *   -1  protocol error (unknown type / max depth exceeded)
     *   >0  frame parsed, number of bytes consumed
     *
     * When $decode is false values are not materialized (no substr, no per-element
     * arrays) — this is the per-read packet-size probe path. When true the parsed
     * value (or null for null bulk / null array) is written to $value.
     *
     * @param string $buffer
     * @param int    $offset
     * @param int    $depth   Current recursion depth, bounded by MAX_DEPTH.
     * @param bool   $decode  Whether to build the value (false = measure only).
     * @param mixed  $value   Receives the parsed value when $decode is true.
     * @return int
     */
    public static function parse(string $buffer, int $offset = 0, int $depth = 0, bool $decode = false, &$value = null): int
    {
        if ($depth > self::MAX_DEPTH) {
            return -1;
        }
        if (!isset($buffer[$offset])) {
            return 0;
        }
        $type = $buffer[$offset];
        $eol = \strpos($buffer, "\r\n", $offset);
        if (false === $eol) {
            return 0;
        }
        switch ($type) {
            case ':':
            case '+':
            case '-':
                if ($decode) {
                    $raw = \substr($buffer, $offset + 1, $eol - $offset - 1);
                    $value = $type === ':' ? (int)$raw : $raw;
                }
                return $eol + 2 - $offset;

            case '$':
                if (\substr($buffer, $offset, 5) === "$-1\r\n") {
                    $value = null;
                    return 5;
                }
                $length = (int)\substr($buffer, $offset + 1, $eol - $offset - 1);
                if ($length < 0) {
                    return 0;
                }
                // The header already fixes the frame size; report it before the body
                // arrives so reads continue until the payload is complete.
                if ($decode) {
                    $value = \substr($buffer, $eol + 2, $length);
                }
                return $eol + 2 + $length + 2 - $offset;

            case '*':
                if (\substr($buffer, $offset, 5) === "*-1\r\n") {
                    $value = null;
                    return 5;
                }
                $count = (int)\substr($buffer, $offset + 1, $eol - $offset - 1);
                if ($count < 0) {
                    return 0;
                }
                $cursor = $eol + 2;
                $values = $decode ? [] : null;
                while ($count-- > 0) {
                    $childValue = null;
                    $childLen = self::parse($buffer, $cursor, $depth + 1, $decode, $childValue);
                    if ($childLen <= 0) {
                        return $childLen;
                    }
                    $cursor += $childLen;
                    if ($decode) {
                        $values[] = $childValue;
                    }
                }
                $value = $values;
                return $cursor - $offset;

            default:
                return -1;
        }
    }

}
