"""Fixed coordinates of the 12 Beijing monitoring stations: (lat, lon)."""

STATIONS: dict[str, tuple[float, float]] = {
    "Aotizhongxin": (39.982, 116.397),
    "Changping": (40.217, 116.230),
    "Dingling": (40.292, 116.220),
    "Dongsi": (39.929, 116.417),
    "Guanyuan": (39.929, 116.339),
    "Gucheng": (39.914, 116.184),
    "Huairou": (40.328, 116.628),
    "Nongzhanguan": (39.937, 116.461),
    "Shunyi": (40.127, 116.655),
    "Tiantan": (39.886, 116.407),
    "Wanliu": (39.987, 116.287),
    "Wanshouxigong": (39.878, 116.352),
}


def get_coordinates(station: str) -> tuple[float, float]:
    """Return (lat, lon) for a station; raise for unknown stations."""
    try:
        return STATIONS[station]
    except KeyError:
        raise ValueError(
            f"Bilinmeyen istasyon: {station!r}. stations.py icindeki STATIONS sozlugune ekleyin."
        ) from None
