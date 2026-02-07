# Databricks notebook source
# MAGIC %pip install xmlschema -q
# MAGIC %pip install lxml -q
# MAGIC %pip install python-gnupg -q
# MAGIC %pip install pytz -q

# COMMAND ----------

dbutils.library.restartPython()  # Restart Python to recognize new packages

# COMMAND ----------

import os
import gnupg
import tempfile
import warnings
import json
import zipfile
import logging
import shutil
import re
import uuid
import traceback
import xml.etree.ElementTree as ET
import xmlschema
import pyspark.sql.functions as F
import inspect
import pytz
import psutil
import builtins

#from XMLGeneratorUtility.Parameters import CNPJ

from collections import defaultdict
from datetime import datetime, date, timezone, timedelta
from xmlschema import XMLResource
from io import BytesIO
from enum import Enum
from pathlib import Path
from typing import Tuple, Optional, Union
from cryptography.utils import CryptographyDeprecationWarning
from lxml import etree
from pyspark.sql import SparkSession, Row
from pyspark.sql.window import Window
from pyspark.sql.functions import *
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DateType, TimestampType, LongType, ArrayType
from pyspark import StorageLevel
from delta.tables import DeltaTable
from functools import reduce
from pyspark.sql.types import BooleanType
