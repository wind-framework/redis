<?php

namespace Wind\Redis;

use Amp\Socket\ConnectContext;
use Amp\Socket\Socket;
use Amp\Socket\SocketConnector;
use Wind\Socket\SimpleTextClient;

/**
 * Wind Framework Redis Client
 */
class Redis extends SimpleTextClient
{

    use Commands;

    private array $config = [];

    /**
     * @var null|int
     */
    private $db = null;

    /**
     * @var string|array|null
     */
    private $password = null;

    /**
     * @var array
     */
    private $subscribes = [];

    /**
     * Create redis connection instance
     *
     * @param string|array $connection Redis connection config index name or config array.
     */
    public function __construct($connection='default')
    {
        parent::__construct();

        if (is_array($connection)) {
            $this->config = $connection;
        } else {
            $this->config = config('redis.'.$connection);
            if ($this->config === null) {
                throw new Exception("Unable to find config for redis connection '$connection'.");
            }
        }

        $this->autoReconnect = $this->config['auto_reconnect'] ?? true;

        if (isset($this->config['reconnect_delay'])) {
            $this->reconnectDelay = $this->config['reconnect_delay'];
        }
    }

    protected function createSocket(SocketConnector $connector): Socket
    {
        $address = 'tcp://'.$this->config['host'].':'.($this->config['port'] ?? 6379);
        $timeout = $this->config['connect_timeout'] ?? 5;

        $connectContext = (new ConnectContext)
            ->withConnectTimeout($timeout);

        return $connector->connect($address, $connectContext);
    }

    protected function authenticate()
    {
        if ($this->password || !empty($this->config['auth'])) {
            $this->auth($this->password ?: $this->config['auth']);
        }

        $db = $this->db ?? $this->config['db'] ?? null;

        if ($db !== null) {
            $this->select($db);
        }
    }

    public function auth($password)
    {
        $result = $this->call('AUTH', [$password], $this->status == self::STATUS_CONNECTING);
        $this->password = $password;
        return $result;
    }

    public function select($db)
    {
        $result = $this->call('SELECT', [$db], $this->status == self::STATUS_CONNECTING);
        $this->db = $db;
        return $result;
    }

    /**
     * subscribe
     *
     * @param callable $callback
     * @param array $channels
     */
    public function subscribe($callback , ...$channels)
    {
        $result = $this->call('SUBSCRIBE', $channels);
        foreach ($channels as $ch) {
            $this->subscribes[$ch] = $callback;
        }
        return $result;
    }

    public function unsubscribe(...$channels)
    {
        $result = $this->call('UNSUBSCRIBE', $channels);
        foreach ($channels as $ch) {
            unset($this->subscribes[$ch]);
        }
        return $result;
    }


    /**
     * psubscribe
     *
     * @param $patterns
     * @param $cb
     */
    public function pSubscribe($callback, ...$patterns)
    {
        $result = $this->call('PSUBSCRIBE', $patterns);
        foreach ($patterns as $ch) {
            $this->subscribes[$ch] = $callback;
        }
        return $result;
    }

    public function pUnsubscribe($patterns)
    {
        $result = $this->call('PUNSUBSCRIBE', $patterns);
        foreach ($patterns as $ch) {
            unset($this->subscribes[$ch]);
        }
        return $result;
    }

    protected function multi()
    {
        $this->call('MULTI', callback: fn() => $this->queuePaused = true);
    }

    protected function exec()
    {
        $arr = $this->call('EXEC', withoutQueue: true);
        $this->queuePaused = false;
        return $arr;
    }

    protected function discard()
    {
        $this->call('DISCARD', withoutQueue: true);
        $this->queuePaused = false;
    }

    /**
     * Start transaction
     *
     * @param callable(Transaction) $inTransactionCallback
     * @return array Result of exec command
     */
    public function transaction(callable $inTransactionCallback)
    {
        $this->multi();
        $transaction = new Transaction($this);
        try {
            $inTransactionCallback($transaction);
            return $this->exec();
        } catch (\Throwable $e) {
            echo $e;
            $this->discard();
            throw $e;
        } finally {
            $this->process();
        }
    }

    public function call($cmd, $args=[], $withoutQueue=false, ?\Closure $callback=null)
    {
        return $this->execute(new Command($cmd, $args, $callback), $withoutQueue);
    }

    public function __call($method, $args)
    {
        return $this->call($method, $args);
    }

    /**
     * close
     */
    protected function cleanResources()
    {
        $this->subscribes = [];
    }

    public function __destruct()
    {
        $this->close();
    }

    /**
     * Return the byte length of the RESP frame in $buffer, or 0 if incomplete.
     *
     * Parses with values disabled: only frame lengths are computed, no payloads
     * are copied. Protocol errors surface as a "complete" length so decode()
     * reports the error instead of re-reading forever.
     */
    protected function bytes(string $buffer): int
    {
        $len = Resp::parse($buffer);
        if ($len > 0) {
            return $len;
        }
        return $len === 0 ? 0 : \strlen($buffer);
    }

}
