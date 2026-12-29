source env/bin/activate

wget -c http://montage.ipac.caltech.edu/docs/Kimages.tar
tar xvf Kimages.tar

python montage_parsl.py