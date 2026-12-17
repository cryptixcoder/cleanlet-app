import 'dart:async';

import 'package:flutter_riverpod/flutter_riverpod.dart';
import 'package:geolocator/geolocator.dart';

/// Thrown when the device's location can't be determined. [message] is
/// user-facing and shown on the home screen next to a Retry button.
class LocationUnavailableException implements Exception {
  const LocationUnavailableException(this.message);
  final String message;

  @override
  String toString() => message;
}

class GeolocationService {
  // A fresh GPS fix can take a long time (or never arrive) right after the
  // permission prompt is accepted. Without a limit the home screen would
  // wait forever and only an app restart would retry.
  static const _fixTimeLimit = Duration(seconds: 15);

  Future<Position> _determineCurrentPosition() async {
    if (!await Geolocator.isLocationServiceEnabled()) {
      throw const LocationUnavailableException('Location services are turned off. Turn them on to see nearby inlets.');
    }

    var permission = await Geolocator.checkPermission();
    if (permission == LocationPermission.denied) {
      permission = await Geolocator.requestPermission();
    }
    if (permission == LocationPermission.denied) {
      throw const LocationUnavailableException('Cleanlet needs your location to show nearby inlets.');
    }
    if (permission == LocationPermission.deniedForever) {
      throw const LocationUnavailableException('Location access is blocked. Allow it for Cleanlet in your device settings.');
    }

    try {
      return await Geolocator.getCurrentPosition(
        locationSettings: const LocationSettings(
          accuracy: LocationAccuracy.high,
          timeLimit: _fixTimeLimit,
        ),
      );
    } on TimeoutException {
      final lastKnown = await Geolocator.getLastKnownPosition();
      if (lastKnown != null) return lastKnown;
      throw const LocationUnavailableException('Couldn\'t get your location. Check your signal and try again.');
    }
  }
}

final locationProvider = Provider<GeolocationService>((ref) {
  return GeolocationService();
});

final positionProvider = FutureProvider.autoDispose<Position>((ref) async {
  return ref.watch(locationProvider)._determineCurrentPosition();
});
