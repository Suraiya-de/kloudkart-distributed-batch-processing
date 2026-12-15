# SparkSession construction package: re-exports the session builder, profiles and override parser.
from .correctness import CORRECTNESS  # settings applied to every session
from .overrides import parse_overrides  # parses --conf key=value pairs
from .profiles import PROFILES  # named tuning profiles
from .session import build_session  # builds a configured SparkSession
