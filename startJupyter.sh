# .bashrc

# Source global definitions
if [ -f /etc/bashrc ]; then
        . /etc/bashrc
fi

# User specific aliases and functions
export SPARK_MAJOR_VERSION=2
export SPARK_HOME=/usr/lib/spark/
export PYSPARK_DRIVER_PYTHON=/opt/conda/anaconda/bin/jupyter
export PYSPARK_PYTHON=/opt/conda/anaconda/bin/python
# disable when need to spark-submit
export PYSPARK_DRIVER_PYTHON_OPTS='notebook'
export PATH=/opt/conda/anaconda/bin/:$PATH
bash
