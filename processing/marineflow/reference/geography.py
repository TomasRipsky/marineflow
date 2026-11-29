"""Coarse ocean regions and the port zones Silver enriches positions with."""

# (lat_min, lat_max, lon_min, lon_max, region). FIRST MATCH WINS, so the specific boxes come before
# the ocean-wide ones they overlap. A position that matches no box is OPEN_OCEAN.
OPEN_OCEAN = "open_ocean"
OCEAN_REGIONS = [
    # A single 30-46N / 6W-42E box would also swallow the Bay of Biscay and the Black Sea.
    (30, 37, -6, 37, "mediterranean"),      # southern basin: Gibraltar, North Africa, Levant
    (37, 46, -1.2, 27.5, "mediterranean"),  # northern basin: Iberian east coast, Adriatic, Aegean
    (65, 90, -180, 180, "arctic_ocean"),
    (-90, -60, -180, 180, "southern_ocean"),
    # The plain Atlantic box below stops at 70W and would hand the US East Coast, the Gulf of
    # Mexico and the Caribbean to the Pacific. Both start east of the Pacific coast of Central America.
    (18, 50, -98, -60, "atlantic_ocean"),   # US East Coast, Gulf of Mexico, Nova Scotia
    (9.2, 18, -88, -60, "atlantic_ocean"),  # Caribbean
    # East Asian marginal seas belong to the Pacific, not to the Indian Ocean box below.
    (1, 60, 103, 147, "pacific_west"),
    (-60, 30, 20, 147, "indian_ocean"),
    (-60, 65, -70, 20, "atlantic_ocean"),
    (-60, 65, -180, -70, "pacific_east"),
    (-60, 65, 147, 180, "pacific_west"),
]

# (lat, lon, half side of the square zone in degrees, port, ISO country of the port)
MAJOR_PORTS = [
    (51.9, 4.1, 0.5, "Rotterdam", "NL"),
    (53.5, 9.9, 0.5, "Hamburg", "DE"),
    (31.2, 121.5, 0.5, "Shanghai", "CN"),
    (22.3, 114.2, 0.3, "Hong Kong", "HK"),
    (1.26, 103.8, 0.5, "Singapore", "SG"),
    (35.4, 139.7, 0.5, "Tokyo", "JP"),
    (33.7, -118.2, 0.5, "Los Angeles", "US"),
    (40.7, -74.0, 0.5, "New York", "US"),
    (-23.9, -46.3, 0.5, "Santos", "BR"),
    (18.9, 72.8, 0.5, "Mumbai", "IN"),
    (25.2, 55.3, 0.3, "Dubai", "AE"),
    (31.26, 32.3, 0.3, "Port Said", "EG"),
    (37.9, 23.7, 0.3, "Piraeus", "GR"),
    (41.3, 2.1, 0.3, "Barcelona", "ES"),
    (43.3, 5.4, 0.3, "Marseille", "FR"),
]

# Flat-earth approximation used for distance_to_port_km: no correction for latitude.
KM_PER_DEGREE = 111.0


def ocean_region(lat, lon):
    """Region of a position, first match wins."""
    for lat_min, lat_max, lon_min, lon_max, region in OCEAN_REGIONS:
        if lat_min <= lat <= lat_max and lon_min <= lon <= lon_max:
            return region
    return OPEN_OCEAN
