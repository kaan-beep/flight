"""Unit tests for producer.py helpers that need no Kafka or PostgreSQL."""

import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import producer  # noqa: E402


def make_state(**overrides):
    """Build an 18-field OpenSky state vector."""
    state = [
        "4bb1c2",      # 0 icao24
        "THY4KN  ",    # 1 callsign (OpenSky pads with spaces)
        "Turkey",      # 2 origin_country
        1726901200,    # 3 time_position
        1726901234,    # 4 last_contact
        28.81,         # 5 longitude
        41.26,         # 6 latitude
        10363.2,       # 7 baro_altitude
        False,         # 8 on_ground
        231.4,         # 9 velocity
        92.5,          # 10 true_track
        -3.25,         # 11 vertical_rate
        None,          # 12 sensors
        10500.0,       # 13 geo_altitude
        "2741",        # 14 squawk
        False,         # 15 spi
        0,             # 16 position_source
        4,             # 17 category
    ]
    for index, value in overrides.items():
        state[int(index.lstrip("i"))] = value
    return state


def test_parse_state_maps_fields():
    flight = producer.parse_state(make_state())
    assert flight["icao24"] == "4bb1c2"
    assert flight["callsign"] == "THY4KN"
    assert flight["origin_country"] == "Turkey"
    assert flight["longitude"] == 28.81
    assert flight["latitude"] == 41.26
    assert flight["altitude_m"] == 10363.2
    assert flight["on_ground"] is False
    assert flight["velocity_ms"] == 231.4
    assert flight["heading_deg"] == 92.5
    assert flight["vertical_rate_ms"] == -3.25
    assert flight["squawk"] == "2741"
    assert flight["category"] == 4
    assert isinstance(flight["timestamp"], int)


def test_parse_state_handles_missing_callsign():
    flight = producer.parse_state(make_state(i1=None))
    assert flight["callsign"] == ""


def test_parse_state_handles_short_vector():
    flight = producer.parse_state(make_state()[:12])
    assert flight["squawk"] is None
    assert flight["category"] == 0


def test_parsed_flight_is_json_serializable():
    encoded = json.dumps(producer.parse_state(make_state()))
    assert json.loads(encoded)["icao24"] == "4bb1c2"


def test_default_region_bbox():
    assert producer.REGION_BBOX == (25.0, -12.0, 60.0, 55.0)
