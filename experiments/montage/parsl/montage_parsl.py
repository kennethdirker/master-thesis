import pandas as pd
import os

import parsl
from parsl.app.app import python_app, bash_app
from parsl import Config
from parsl.executors import HighThroughputExecutor
from parsl.providers import SlurmProvider
from parsl.launchers import SrunLauncher
from parsl.data_provider.files import File


config = Config(
    executors=[
        HighThroughputExecutor(
            max_workers_per_node=4,
            provider=SlurmProvider(
                account="kdirker",
                walltime="0:15:00",
                nodes_per_block=1,
                cores_per_node=16,
                launcher=SrunLauncher(),
                # worker_init="source /var/scratch/kdirker/master-thesis/run_test/parsl/env/bin/activate",
            )
        )
    ]
)

parsl.load(config)


cwd = os.getcwd()

import io
from MontagePy.main import (
    mImgtbl,
    mMakeHdr,
    mAdd,
    mOverlaps,
    mFitExec,
    mBgModel
)

mImgtbl(os.path.join(cwd,'Kimages/'),
        File(os.path.join(cwd,'Kimages.tbl')))

mMakeHdr(File(os.path.join(cwd,'Kimages.tbl')), 
         File(os.path.join(cwd,'Ktemplate.hdr')))

os.mkdir(os.path.join(cwd,'Kprojdir/'))



@python_app
def mProject_parsl(inputs=  [], outputs = []):
    '''
    This is the Parsl Function that executes the mProject on each input image 
    and outputs the FITS file to the Kprojdir directory.
    '''
    from MontagePy.main import mProject
    return mProject(inputs[0], outputs[0], inputs[1])


output = []
list_of_images = os.listdir(os.path.join(cwd,'Kimages/'))
for image in list_of_images:
    '''
    For each image, we capture the input image and output image.
    We also feed the template header for each image.
    The inputs and outputs are then fed into the Parsl function
    '''
    input_image = File(os.path.join(cwd, 'Kimages/' + image))
    output_image = File(os.path.join(cwd, 'Kprojdir/hdu0_' + image))
    template = File(os.path.join(cwd,'Ktemplate.hdr'))

    output.append(mProject_parsl(inputs=[input_image, template],
                                 outputs = [output_image]))
    
output = [i.result() for i in output]

mImgtbl(os.path.join(cwd,'Kprojdir/'), File(os.path.join(cwd,'images.tbl')))
mAdd(File(os.path.join(cwd,'images.tbl')), 
     File(os.path.join(cwd,'Ktemplate.hdr')), 
     File(os.path.join(cwd,'m17_uncorrected.fits')))

mOverlaps(File(os.path.join(cwd,'images.tbl')), File(os.path.join(cwd,'diffs.tbl')))
os.mkdir(os.path.join(cwd,'diffdir/'))

@python_app
def mDiff_parsl(inputs=[], outputs = []):
    '''
    The Parsl function for evaluating mDiff function over all input images.
    This replaces the mDiffExec function.
    '''

    from MontagePy.main import mDiff 
    return mDiff(inputs[0], inputs[1], outputs[0], inputs[2])



'''
This cell involves essential data processing that is required to 
feed individual images into the Parsl function for mDiff.

We extract the the two images for each file (normal image and _area image).
We also extract the output image directory.
'''
df = pd.read_csv('diffs.tbl', comment='#', delim_whitespace=True).drop(0)
images1 = list(df['|.1'])
images2 = list(df['cntr2'])
outputs = list(df['|.2'])

outputs_2 = []
for i in range(len(images1)):
    '''
    In the for loop, we extract individual input images along with output_file directory.
    The inputs along with the template header are fed into the mDiff_parsl function.
    '''
    image1 = File(os.path.join(cwd,'Kprojdir/' + images1[i]))
    image2 = File(os.path.join(cwd,'Kprojdir/' + images2[i]))
    output_file = File(os.path.join(cwd,'diffdir/' + outputs[i]))
    template = File(os.path.join(cwd,'Ktemplate.hdr'))
    
    outputs_2.append(mDiff_parsl(inputs=[image1, image2, template],
                                 outputs = [output_file]))
    
outputs_2 = [i.result() for i in outputs_2]
mFitExec(File(os.path.join(cwd,'diffs.tbl')), 
                 File(os.path.join(cwd,'fits.tbl')), 
                 os.path.join(cwd,'diffdir/'))
mBgModel(File(os.path.join(cwd,'images.tbl')), 
                 File(os.path.join(cwd,'fits.tbl')), 
                 File(os.path.join(cwd,'corrections.tbl')))
os.mkdir(os.path.join(cwd,'corrdir'))


'''
This cell involves essential data processing that is required to 
feed individual images into the Parsl function for mBackground.

We extract the correction values for each image along with image id that we'll use for matching each image.
We also get the image table to get the directory of each image
'''
corrections = pd.read_csv('corrections.tbl', comment='|', delim_whitespace=True)
corrections.loc[90] = list(corrections.columns)
corrections.columns = ['id','a','b','c']

for i in range(len(corrections)):
    corrections['id'][i] = int(corrections['id'][i])
    
images_table = pd.read_csv('images.tbl', comment='|', delim_whitespace=True)



@python_app
def mBackground_parsl(inputs=[], outputs = []):
    '''
    The Parsl function for evaluating mBackground function over all input images and correct them.
    This replaces the mBgExec function.
    '''
    from MontagePy.main import mBackground
    return mBackground(inputs[0], 
                       outputs[0], 
                       inputs[1],
                       inputs[2],
                       inputs[3])

outputs_mb = []
for i in range(len(images_table)):
    '''
    In the for loop, we extract individual input images along with output_image directory.
    The inputs along with the correction values are fed into the mBackground_parsl function.
    '''
    input_image = list(images_table['fitshdr'])[i]
    file_name = (list(images_table['fitshdr'])[i]).replace(cwd + '/Kprojdir/', '')
    output_image = os.path.join(cwd + '/corrdir',file_name)
    correction_values = list(corrections.loc[ corrections['id'] == i ].values[0])
    outputs_mb.append(mBackground_parsl(inputs = [File(input_image), correction_values[1], correction_values[2], correction_values[3]],
                        outputs = [File(output_image)]))
outputs_mb = [i.result() for i in outputs_mb]

mAdd(File(os.path.join(cwd,'images.tbl')), 
     File(os.path.join(cwd,'Ktemplate.hdr')), 
     File(os.path.join(cwd,'m17.fits')))