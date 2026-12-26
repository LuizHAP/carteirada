import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _caminho  # noqa: E402,F401
import nuvem  # noqa: E402

nuvem.preparar()


class handler(nuvem.Agendada):
    trabalho = staticmethod(nuvem.rodar_pesadas)
