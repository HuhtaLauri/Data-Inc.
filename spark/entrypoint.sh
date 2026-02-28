#!/bin/bash
chown -R spark:spark /home/spark/notebooks
chown -R spark:spark /home/spark/.local 2>/dev/null || mkdir -p /home/spark/.local && chown -R spark:spark /home/spark/.local
exec su spark -c "HOME=/home/spark jupyter notebook --ip=0.0.0.0 --port=8888 --no-browser --notebook-dir=/home/spark/notebooks"
