<?php

declare(strict_types=1);

/**
 * The configuration of silent_runner.php. Four beats until a socket counts as silent, so an answer that comes late on
 * a busy machine is still in time.
 */

return ['heartbeatSeconds' => 1, 'silentAfterSeconds' => 4];
