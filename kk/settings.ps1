# Reads the optional KK_DATA, KK_ENV and KK_PROFILE environment variables and sets their defaults.

$Data = if ($env:KK_DATA) { $env:KK_DATA } else { "history" }  # dataset folder to use: history (full) unless KK_DATA says otherwise
$KkEnv = if ($env:KK_ENV) { $env:KK_ENV } else { "prod" }  # table namespace prefix: prod unless KK_ENV says otherwise
$SparkProfile = if ($env:KK_PROFILE) { $env:KK_PROFILE } else { "tuned" }  # Spark tuning profile: tuned unless KK_PROFILE says otherwise
