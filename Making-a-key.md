Welcome to the udot-atspm-development wiki!
1. Open PowerShell as Administrator.

2. Navigate to the `ATSPM` folder:

   ```powershell

   cd path\to\ATSPM

   ```

3. Run the following commands to create the certs folder and generate the certificates:

   ```powershell

   mkdir nginx\certs

   openssl req -x509 -nodes -days 365 -newkey rsa:2048 -keyout nginx\certs\aspnetapp.key -out nginx\certs\aspnetapp.crt -subj "/CN=localhost"

   openssl pkcs12 -export -out nginx\certs\aspnetapp.pfx -inkey nginx\certs\aspnetapp.key -in nginx\certs\aspnetapp.crt -passout pass:password

   ```

if you are getting an eror about not having openssl on you machine do this

`docker run --rm -v ${PWD}\nginx\certs:/certs alpine/openssl ``
  `req -x509 -nodes -days 365 -newkey rsa:2048 ``
  `-keyout /certs/aspnetapp.key ``
  `-out /certs/aspnetapp.crt ``
  `-subj "/CN=localhost"`

`docker run --rm -v ${PWD}\nginx\certs:/certs alpine/openssl ``
  `pkcs12 -export ``
  `-out /certs/aspnetapp.pfx ``
  `-inkey /certs/aspnetapp.key ``
  `-in /certs/aspnetapp.crt ``
  `-passout pass:password`



4. These files are now used by the Docker services via a volume mount defined in the `.env` file:

   ```env

   CERT_LOCATION=./nginx/certs:/root/.aspnet/https:ro
 