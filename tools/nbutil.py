"""Tiny helper so each notebook is authored as plain Python text (reviewable in git) and then executed."""
import nbformat as nbf
from pathlib import Path


class NB:
    def __init__(self):
        self.cells = []

    def md(self, s):
        self.cells.append(nbf.v4.new_markdown_cell(s.strip("\n")))

    def code(self, s):
        self.cells.append(nbf.v4.new_code_cell(s.strip("\n")))

    def write(self, path):
        nb = nbf.v4.new_notebook()
        nb.cells = self.cells
        nb.metadata["kernelspec"] = {"name": "python3", "display_name": "Python 3", "language": "python"}
        Path(path).write_text(nbf.writes(nb))
        print("wrote", path, len(self.cells), "cells")
