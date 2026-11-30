"""Scenic clock for METS-R-authoritative transit visualization.

Scenic retains 0.1-second steps. The driver batches METS-R advances and copies
bus poses into CARLA every five simulation seconds (or at an earlier demand
boundary/request end). This marker is not spawned as a CARLA traffic actor.
"""
param town = "Town12"
param queue_spacing = Range(0.65, 1.05)

ego = new Object at 0@0
record simulation().currentTime as transit_tick
