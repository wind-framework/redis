<?php

namespace Wind\Redis;

use Amp\DeferredFuture;
use Amp\Future;
use Closure;
use Wind\Socket\AtomicCallback;
use Wind\Socket\SimpleTextCommand;

class Command implements SimpleTextCommand, AtomicCallback {

    public DeferredFuture $deferred;

    /**
     * @param string $cmd
     * @param array $args
     * @param Closure $callback And atomic callback after current command and before next command.
     */
    public function __construct(public string $cmd, public array $args, private ?Closure $callback=null)
    {
        $this->deferred = new DeferredFuture();
    }

    public function getFuture(): Future
    {
        return $this->deferred->getFuture();
    }

    public function encode(): string
    {
        if (count($this->args) === 0) {
            return strtoupper($this->cmd)."\r\n";
        }

        $data = [strtoupper($this->cmd), ...$this->args];

        $cmd = '';
        $count = \count($data);
        foreach ($data as $item) {
            if (\is_array($item)) {
                $count += \count($item) - 1;
                foreach ($item as $str) {
                    $cmd .= '$' . \strlen($str) . "\r\n$str\r\n";
                }
            } else {
                $cmd .= '$' . \strlen($item) . "\r\n$item\r\n";
            }
        }

        return "*$count\r\n$cmd";
    }

    private function decode($buffer)
    {
        $value = null;
        $len = Resp::parse($buffer, decode: true, value: $value);
        if ($len <= 0) {
            return ['!', "protocol error, got '".($buffer[0] ?? '')."' as reply type byte."];
        }
        return [$buffer[0], $value];
    }

    public function resolve(string|\Throwable $buffer)
    {
        if ($buffer instanceof \Throwable) {
            $this->deferred->error($buffer);
            return;
        }

        [$type, $data] = $this->decode($buffer);

        //!号代表协议解析错误
        if ($type !== '-' && $type !== '!') {
            if ($type === '+' && $data === 'OK') {
                $this->deferred->complete(true);
            } else {
                $this->deferred->complete($data);
            }
        } else {
            $this->deferred->error(new Exception($data));
        }
    }

    /**
     * Buffer to send
     * @return array
     */
    public function buffer()
    {
        return [$this->cmd, ...$this->args];
    }

    public function callback()
    {
        if ($this->callback !== null) {
            call_user_func($this->callback);
        }
    }

}
