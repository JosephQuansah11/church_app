"""
EchoBridge Reactive Streams
Joseph Quansah Kotei
"""
from .sources import AudioSource
from .sinks import AudioSinks
from .flows import ProcessingFlows
from .graph import TranslationGraph
from .vad_integration import VADIntegration

__all__ = [
    'AudioSource',
    'AudioSinks', 
    'ProcessingFlows',
    'TranslationGraph',
    'VADIntegration'
]

__version__ = '0.1.0'
__author__ = 'Joseph Quansah Kotei'