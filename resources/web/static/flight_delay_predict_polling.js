var socket = io();
var currentPredictionId = null;

$("#flight_delay_classification").submit(function(event) {
  event.preventDefault();

  $("#result").html("Processing...");

  $.post(
    "/flights/delays/predict/classify_realtime",
    $("#flight_delay_classification").serialize(),
    function(data) {
      var response = JSON.parse(data);

      if (response.status == "OK") {
        currentPredictionId = response.id;
        console.log("Waiting websocket prediction for UUID:", currentPredictionId);
      }
    }
  );
});

socket.on("prediction_response", function(response) {
  console.log("Prediction received from websocket:", response);
  renderPage(response);
});

function renderPage(response) {
  var displayMessage = "";

  if (response.Prediction == 0 || response.Prediction == "0") {
    displayMessage = "Flight expected to be on time.";
  } else if (response.Prediction == 1 || response.Prediction == "1") {
    displayMessage = "Flight expected to have a small delay.";
  } else if (response.Prediction == 2 || response.Prediction == "2") {
    displayMessage = "Flight expected to have a moderate delay.";
  } else if (response.Prediction == 3 || response.Prediction == "3") {
    displayMessage = "Flight expected to have a large delay.";
  } else {
    displayMessage = "Prediction received: " + response.Prediction;
  }

  $("#result").html(
    "<h3>" + displayMessage + "</h3>" +
    "<p><strong>Route:</strong> " + response.Origin + "-" + response.Dest + "</p>" +
    "<p><strong>Carrier:</strong> " + response.Carrier + "</p>" +
    "<p><strong>Departure delay:</strong> " + response.DepDelay + "</p>" +
    "<p><strong>Distance:</strong> " + response.Distance + "</p>"
  );
}
