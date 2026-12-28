TRANSPILER=/var/scratch/kdirker/master-thesis/transpile/Transpiler/src/CWL2DASK/transpiler.py

if [[ $# -eq 0 ]] ; then
    echo 'Argument missing: Directory containing CWL and PWF workflow'
    exit 0
fi

source pwf_env/bin/activate
cd $1

if [ -d "pwf-wf" ]; then
    rm -rf "pwf-wf"
fi
pwd
mkdir pwf-wf
python $TRANSPILER -ci cwl-wf/main.cwl -o pwf-wf/main.py
# python $TRANSPILER --slurm -ci cwl-wf/main.cwl -o pwf-wf/main.py
cp -r dask-wf/data pwf-wf/data
cp -r dask-wf/bin pwf-wf/bin 
cp -r cwl-wf/config.yml pwf-wf/config.yml 
# cp ../run_pwf.sh pwf-wf/run_pwf.sh
# chmod +x pwf-wf/run_pwf.sh

echo
echo "config.yml: Dont forget to make input yaml paths absolute!"
echo "main.py: Dont forget to edit the SLURM config!"
echo "main.py: Dont forget to remove _shell() '+ runtime.outdir + \"/\"'!"
echo "main.py: Convert JS in _folder/_shell to python to remove JS2Py bug"