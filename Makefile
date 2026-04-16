build:
	rm -r ./dist
	mkdir -p ./dist
	cp -rf ./src/works/* ./dist
	cd ./src/libs && zip -r ../../dist/libs.zip .
	cd ./src/conf && zip -r ../../dist/conf.zip .
	cd ./src/works && zip -r ../../dist/works.zip .


deployment: 
	rm -r ./deploy
	mkdir -p ./deploy
	cp ./src/*.py ./deploy
	cd ./src/libs && zip -r ../../deploy/libs.zip .
	cd ./src/works && zip -r ../../deploy/works.zip .
	cd ./src/conf && zip -r ../../deploy/conf.zip .

release:
	rm -r ./prod
	mkdir -p ./prod
	cp ./src/*.py ./prod
	cd ./src/libs && zip -r ../../prod/libs.zip .
	cd ./src/works && zip -r ../../prod/works.zip .
	cd ./src/conf && zip -r ../../prod/conf.zip .
