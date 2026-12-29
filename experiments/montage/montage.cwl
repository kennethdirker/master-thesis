#!/usr/bin/env cwl-runner
# Montage mosaic workflow (CWL translation of montage.py).
#
# All processes live in this one file in a $graph; run with:
#   cwltool montage.cwl#main job.yml
#
# Example job.yml:
#   images:
#     - {class: File, path: data/img1.fits}
#     - {class: File, path: data/img2.fits}
#   mosaic_name: m17.fits
cwlVersion: v1.2

$graph:

  # ---------------------------------------------------------------- #
  # CommandLineTools (one per @task() function, plus the two helper
  # commands used by configure_montage)
  # ---------------------------------------------------------------- #

  # mimgtbl: used both by configure_montage (raw images) and by the
  # mimgtbl task (reprojected images).
  - id: mimgtbl
    class: CommandLineTool
    label: Montage mImgtbl - extract FITS header geometry into a table
    requirements:
      InlineJavascriptRequirement: {}
      InitialWorkDirRequirement:
        listing:
          - entryname: images
            entry: |
              $({class: "Directory", basename: "images", listing: inputs.images})
    baseCommand: mImgtbl
    arguments:
      - images
      - $(inputs.tbl_name)
    inputs:
      images:
        type: File[]
        doc: Input image files (staged into a directory for mImgtbl).
      tbl_name:
        type: string
        doc: Name of the output image metadata table.
    outputs:
      tbl_path:
        type: File
        outputBinding:
          glob: $(inputs.tbl_name)

  - id: mmakehdr
    class: CommandLineTool
    label: Montage mMakeHdr - create a header bounding the image table
    baseCommand: mMakeHdr
    arguments:
      - $(inputs.img_tbl.path)
      - $(inputs.hdr_name)
    inputs:
      img_tbl:
        type: File
      hdr_name:
        type: string
    outputs:
      img_hdr:
        type: File
        outputBinding:
          glob: $(inputs.hdr_name)

  - id: mproject
    class: CommandLineTool
    label: Montage mProject - reproject one image to a header template
    requirements:
      InlineJavascriptRequirement: {}
    baseCommand: mProject
    arguments:
      - $(inputs.input_path.path)
      - $("hdu0_" + inputs.input_path.basename)
      - $(inputs.template_path.path)
    inputs:
      input_path:
        type: File
        doc: FITS file to reproject.
      template_path:
        type: File
        doc: FITS header file defining the desired output.
    outputs:
      output_path:
        type: File
        secondaryFiles:
          - pattern: ^_area.fits
            required: true
        outputBinding:
          glob: $("hdu0_" + inputs.input_path.basename)

  - id: moverlaps
    class: CommandLineTool
    label: Montage mOverlaps - generate list of overlapping image pairs
    baseCommand: mOverlaps
    arguments:
      - $(inputs.img_tbl.path)
      - $(inputs.diffs_name)
    inputs:
      img_tbl:
        type: File
      diffs_name:
        type: string
        default: diffs.tbl
    outputs:
      diffs_tbl:
        type: File
        outputBinding:
          glob: $(inputs.diffs_name)

  - id: mdiff
    class: CommandLineTool
    label: Montage mDiff - subtract one reprojected image from another
    baseCommand: mDiff
    arguments:
      - $(inputs.image_1.path)
      - $(inputs.image_2.path)
      - $(inputs.output_name)
      - $(inputs.template.path)
    inputs:
      image_1:
        type: File
        secondaryFiles:
          - pattern: ^_area.fits
            required: true
      image_2:
        type: File
        secondaryFiles:
          - pattern: ^_area.fits
            required: true
      template:
        type: File
      output_name:
        type: string
        doc: Output difference image filename.
    outputs:
      output_path:
        type: File
        secondaryFiles:
          - pattern: ^_area.fits
            required: false
        outputBinding:
          glob: $(inputs.output_name)

  - id: bgexec_prep
    class: CommandLineTool
    label: Montage mFitExec + mBgModel - compute background corrections
    requirements:
      InlineJavascriptRequirement: {}
      ShellCommandRequirement: {}
      InitialWorkDirRequirement:
        listing:
          - entryname: diffs
            entry: |
              $({
                class: "Directory",
                basename: "diffs",
                listing: inputs.diffs.concat(
                  inputs.diffs.reduce(function (acc, f) {
                    return acc.concat(f.secondaryFiles || []);
                  }, [])
                )
              })
    arguments:
      - shellQuote: false
        valueFrom: >-
          mFitExec $(inputs.diffs_table.path) fits.tbl diffs &&
          mBgModel $(inputs.img_table.path) fits.tbl corrections.tbl
    inputs:
      img_table:
        type: File
        doc: Reprojected image metadata list.
      diffs_table:
        type: File
        doc: Table listing the difference images.
      diffs:
        type: File[]
        secondaryFiles:
          - pattern: ^_area.fits
            required: false
        doc: Difference images (staged into a directory).
    outputs:
      corrections_tbl:
        type: File
        outputBinding:
          glob: corrections.tbl
      fits_tbl:
        type: File
        outputBinding:
          glob: fits.tbl

  - id: mbackground
    class: CommandLineTool
    label: Montage mBackground - subtract a planar background from an image
    baseCommand: mBackground
    arguments:
      - $(inputs.in_image.path)
      - $(inputs.in_image.basename)
      - $(inputs.a)
      - $(inputs.b)
      - $(inputs.c)
    inputs:
      in_image:
        type: File
        secondaryFiles:
          - pattern: ^_area.fits
            required: false
      a:
        type: double
        doc: A coefficient in (A*x + B*y + C).
      b:
        type: double
        doc: B coefficient in (A*x + B*y + C).
      c:
        type: double
        doc: C level in (A*x + B*y + C).
    outputs:
      out_image:
        type: File
        outputBinding:
          glob: $(inputs.in_image.basename)

  - id: madd
    class: CommandLineTool
    label: Montage mAdd - coadd reprojected images into a mosaic
    requirements:
      InlineJavascriptRequirement: {}
      InitialWorkDirRequirement:
        listing:
          # Corrected images plus the area files of the reprojected images
          # (same basenames as the projected images) in one directory.
          - entryname: corrections
            entry: |
              $({
                class: "Directory",
                basename: "corrections",
                listing: inputs.corrected.concat(
                  inputs.projected.reduce(function (acc, f) {
                    return acc.concat(f.secondaryFiles || []);
                  }, [])
                )
              })
    baseCommand: mAdd
    arguments:
      - prefix: -p
        valueFrom: corrections
      - $(inputs.images_table.path)
      - $(inputs.template_header.path)
      - $(inputs.out_name)
    inputs:
      images_table:
        type: File
        doc: Metadata table of the images to be coadded.
      template_header:
        type: File
        doc: FITS header template for the output mosaic.
      corrected:
        type: File[]
        doc: Background-corrected images.
      projected:
        type: File[]
        secondaryFiles:
          - pattern: ^_area.fits
            required: true
        doc: Reprojected images (used for their area files).
      out_name:
        type: string
    outputs:
      out_image:
        type: File
        outputBinding:
          glob: $(inputs.out_name)

  # ---------------------------------------------------------------- #
  # ExpressionTools replacing the pandas-based table parsing that the
  # Python code performs between task submissions.
  # ---------------------------------------------------------------- #

  - id: parse_overlaps
    class: ExpressionTool
    label: Parse diffs.tbl into lists of image pairs and diff names
    requirements:
      InlineJavascriptRequirement: {}
    inputs:
      diffs_table:
        type: File
        loadContents: true
      projected:
        type: File[]
    outputs:
      images1: File[]
      images2: File[]
      outputs: string[]
    expression: |
      ${
        var byName = {};
        inputs.projected.forEach(function (f) { byName[f.basename] = f; });
        var images1 = [], images2 = [], outs = [];
        inputs.diffs_table.contents.split("\n").forEach(function (line) {
          line = line.trim();
          if (line === "" || line[0] === "|" || line[0] === "\\") { return; }
          // columns: cntr1 cntr2 plus minus diff
          var t = line.split(/\s+/);
          if (t.length < 5) { return; }
          images1.push(byName[t[2]]);
          images2.push(byName[t[3]]);
          outs.push(t[4]);
        });
        return {images1: images1, images2: images2, outputs: outs};
      }

  - id: parse_corrections
    class: ExpressionTool
    label: Parse corrections.tbl into per-image planar background coefficients
    requirements:
      InlineJavascriptRequirement: {}
    inputs:
      images_table:
        type: File
        loadContents: true
      corrections_table:
        type: File
        loadContents: true
      projected:
        type: File[]
    outputs:
      images: File[]
      a: double[]
      b: double[]
      c: double[]
    expression: |
      ${
        function dataRows(text) {
          return text.split("\n").map(function (l) { return l.trim(); })
            .filter(function (l) {
              return l !== "" && l[0] !== "|" && l[0] !== "\\";
            })
            .map(function (l) { return l.split(/\s+/); });
        }
        var byName = {};
        inputs.projected.forEach(function (f) { byName[f.basename] = f; });

        var coeff = {};
        dataRows(inputs.corrections_table.contents).forEach(function (t) {
          coeff[parseInt(t[0], 10)] =
            [parseFloat(t[1]), parseFloat(t[2]), parseFloat(t[3])];
        });

        var images = [], a = [], b = [], c = [];
        dataRows(inputs.images_table.contents).forEach(function (t) {
          var id = parseInt(t[0], 10);            // cntr column
          var fname = t[t.length - 1];            // fname column
          var base = fname.split("/").pop();
          if (byName[base] === undefined || coeff[id] === undefined) { return; }
          images.push(byName[base]);
          a.push(coeff[id][0]);
          b.push(coeff[id][1]);
          c.push(coeff[id][2]);
        });
        return {images: images, a: a, b: b, c: c};
      }

  # ---------------------------------------------------------------- #
  # Main workflow (MontageApp.run)
  # ---------------------------------------------------------------- #

  - id: main
    class: Workflow
    label: Montage mosaic workflow
    requirements:
      ScatterFeatureRequirement: {}
      StepInputExpressionRequirement: {}
      InlineJavascriptRequirement: {}
    inputs:
      images:
        type: File[]
        doc: Input FITS images (the *.fits files of the image folder).
      img_tbl_name:
        type: string
        default: Kimages.tbl
      img_hdr_name:
        type: string
        default: Kimages.hdr
      mosaic_name:
        type: string
        default: m17.fits
    outputs:
      mosaic:
        type: File
        outputSource: madd/out_image
      header:
        type: File
        outputSource: make_hdr/img_hdr
      projected_images:
        type: File[]
        outputSource: mproject/output_path
      difference_images:
        type: File[]
        outputSource: mdiff/output_path
      corrections_table:
        type: File
        outputSource: bgexec_prep/corrections_tbl
      corrected_images:
        type: File[]
        outputSource: mbackground/out_image

    steps:
      # configure_montage: mImgtbl + mMakeHdr on the raw images
      configure_imgtbl:
        run: "#mimgtbl"
        in:
          images: images
          tbl_name: img_tbl_name
        out: [tbl_path]

      make_hdr:
        run: "#mmakehdr"
        in:
          img_tbl: configure_imgtbl/tbl_path
          hdr_name: img_hdr_name
        out: [img_hdr]

      # Projections (one task per image)
      mproject:
        run: "#mproject"
        scatter: input_path
        in:
          input_path: images
          template_path: make_hdr/img_hdr
        out: [output_path]

      # Image table of the reprojected images
      mimgtbl:
        run: "#mimgtbl"
        in:
          images: mproject/output_path
          tbl_name:
            default: images.tbl
        out: [tbl_path]

      moverlaps:
        run: "#moverlaps"
        in:
          img_tbl: mimgtbl/tbl_path
          diffs_name:
            default: diffs.tbl
        out: [diffs_tbl]

      # Replaces pd.read_csv(diffs_tbl) + column extraction
      parse_overlaps:
        run: "#parse_overlaps"
        in:
          diffs_table: moverlaps/diffs_tbl
          projected: mproject/output_path
        out: [images1, images2, outputs]

      # Differences (one task per overlapping pair)
      mdiff:
        run: "#mdiff"
        scatter: [image_1, image_2, output_name]
        scatterMethod: dotproduct
        in:
          image_1: parse_overlaps/images1
          image_2: parse_overlaps/images2
          template: make_hdr/img_hdr
          output_name: parse_overlaps/outputs
        out: [output_path]

      # mFitExec + mBgModel
      bgexec_prep:
        run: "#bgexec_prep"
        in:
          img_table: mimgtbl/tbl_path
          diffs_table: moverlaps/diffs_tbl
          diffs: mdiff/output_path
        out: [corrections_tbl, fits_tbl]

      # Replaces pd.read_csv(corrections_tbl) + pd.read_csv(img_tbl)
      parse_corrections:
        run: "#parse_corrections"
        in:
          images_table: mimgtbl/tbl_path
          corrections_table: bgexec_prep/corrections_tbl
          projected: mproject/output_path
        out: [images, a, b, c]

      # Background removal (one task per image)
      mbackground:
        run: "#mbackground"
        scatter: [in_image, a, b, c]
        scatterMethod: dotproduct
        in:
          in_image: parse_corrections/images
          a: parse_corrections/a
          b: parse_corrections/b
          c: parse_corrections/c
        out: [out_image]

      # Final co-addition
      madd:
        run: "#madd"
        in:
          images_table: mimgtbl/tbl_path
          template_header: make_hdr/img_hdr
          corrected: mbackground/out_image
          projected: mproject/output_path
          out_name: mosaic_name
        out: [out_image]
